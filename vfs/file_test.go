package vfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/fstest/mockfs"
	"github.com/rclone/rclone/fstest/mockobject"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func fileCreate(t *testing.T, mode vfscommon.CacheMode) (r *fstest.Run, vfs *VFS, fh *File, item fstest.Item) {
	opt := vfscommon.Opt
	opt.CacheMode = mode
	opt.WriteBack = writeBackDelay
	r, vfs = newTestVFSOpt(t, &opt)

	file1 := r.WriteObject(context.Background(), "dir/file1", "file1 contents", t1)
	r.CheckRemoteItems(t, file1)

	node, err := vfs.Stat("dir/file1")
	require.NoError(t, err)
	require.True(t, node.Mode().IsRegular())

	return r, vfs, node.(*File), file1
}

func TestFileMethods(t *testing.T) {
	r, vfs, file, _ := fileCreate(t, vfscommon.CacheModeOff)

	// String
	assert.Equal(t, "dir/file1", file.String())
	assert.Equal(t, "<nil *File>", (*File)(nil).String())

	// IsDir
	assert.Equal(t, false, file.IsDir())

	// IsFile
	assert.Equal(t, true, file.IsFile())

	// Mode
	assert.Equal(t, os.FileMode(vfs.Opt.FilePerms), file.Mode())

	// Name
	assert.Equal(t, "file1", file.Name())

	// Path
	assert.Equal(t, "dir/file1", file.Path())

	// Sys
	assert.Equal(t, nil, file.Sys())

	// SetSys
	file.SetSys(42)
	assert.Equal(t, 42, file.Sys())

	// Inode
	assert.NotEqual(t, uint64(0), file.Inode())

	// Node
	assert.Equal(t, file, file.Node())

	// ModTime
	assert.WithinDuration(t, t1, file.ModTime(), r.Fremote.Precision())

	// Size
	assert.Equal(t, int64(14), file.Size())

	// Sync
	assert.NoError(t, file.Sync())

	// DirEntry
	assert.Equal(t, file.o, file.DirEntry())

	// Dir
	assert.Equal(t, file.d, file.Dir())

	// VFS
	assert.Equal(t, vfs, file.VFS())
}

func testFileHash(t *testing.T, cacheMode vfscommon.CacheMode) {
	const (
		oldHash = "0ef726ce9b1a7692357ff70dd321d595" // md5 of "file1 contents"
		newHash = "24d459a81449d7210c8f9a86c2913034" // md5 of "NEW"
	)
	ctx := context.Background()
	_, vfs, file, _ := fileCreate(t, cacheMode)

	// An unmodified file reads its hash from the remote object
	hashSum, err := file.Hash(ctx, hash.MD5)
	require.NoError(t, err)
	assert.Equal(t, oldHash, hashSum)

	// Reading the file may leave an unmodified copy in the cache which
	// must not be used in place of the remote object
	fd, err := vfs.OpenFile("dir/file1", os.O_RDONLY, 0777)
	require.NoError(t, err)
	_, err = io.ReadAll(fd)
	require.NoError(t, err)
	require.NoError(t, fd.Close())

	hashSum, err = file.Hash(ctx, hash.MD5)
	require.NoError(t, err)
	assert.Equal(t, oldHash, hashSum)

	// While a writer is open the file is modified in the cache but not
	// written back yet, so the hash comes from the cached copy
	flags := os.O_WRONLY | os.O_TRUNC
	if cacheMode == vfscommon.CacheModeMinimal {
		// Only files opened for read and write are cached in minimal mode
		flags = os.O_RDWR | os.O_TRUNC
	}
	fd, err = vfs.OpenFile("dir/file1", flags, 0777)
	require.NoError(t, err)
	_, err = fd.WriteString("NEW")
	require.NoError(t, err)

	hashSum, err = file.Hash(ctx, hash.MD5)
	require.NoError(t, err)
	if cacheMode >= vfscommon.CacheModeMinimal {
		require.NotNil(t, vfs.cache.DirtyItem(file.CachePath()), "cache item not dirty")
		assert.Equal(t, newHash, hashSum)
	} else {
		// Without a cache there is no local copy to read
		assert.Equal(t, oldHash, hashSum)
	}

	// Once written back the hash comes from the remote object again
	require.NoError(t, fd.Close())
	vfs.WaitForWriters(waitForWritersDelay)

	if vfs.cache != nil {
		assert.Nil(t, vfs.cache.DirtyItem(file.CachePath()), "cache item still dirty")
	}
	hashSum, err = file.Hash(ctx, hash.MD5)
	require.NoError(t, err)
	assert.Equal(t, newHash, hashSum)
}

func TestFileHash(t *testing.T) {
	t.Run("CacheModeOff", func(t *testing.T) {
		testFileHash(t, vfscommon.CacheModeOff)
	})
	t.Run("CacheModeMinimal", func(t *testing.T) {
		testFileHash(t, vfscommon.CacheModeMinimal)
	})
	t.Run("CacheModeWrites", func(t *testing.T) {
		testFileHash(t, vfscommon.CacheModeWrites)
	})
	t.Run("CacheModeFull", func(t *testing.T) {
		testFileHash(t, vfscommon.CacheModeFull)
	})
}

func TestFileModTimeConcurrentRename(t *testing.T) {
	r, vfs, file, item := fileCreate(t, vfscommon.CacheModeWrites)
	if !operations.CanServerSideMove(r.Fremote) {
		t.Skip("skip as can't rename files")
	}

	started, stop, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		close(started)
		for {
			select {
			case <-stop:
				return
			default:
				_ = file.ModTime()
				runtime.Gosched()
			}
		}
	}()
	defer func() {
		close(stop)
		<-done
	}()
	<-started

	from, to := item.Path, "renamed"
	for range 200 {
		require.NoError(t, vfs.Rename(from, to))
		from, to = to, from
		runtime.Gosched()
	}
	item.Path = from
	r.CheckRemoteItems(t, item)
}

func testFileSetModTime(t *testing.T, cacheMode vfscommon.CacheMode, open bool, write bool) {
	if !canSetModTimeValue {
		t.Skip("can't set mod time")
	}
	r, vfs, file, file1 := fileCreate(t, cacheMode)
	if !canSetModTime(t, r) {
		t.Skip("can't set mod time")
	}

	var (
		err      error
		fd       Handle
		contents = "file1 contents"
	)
	if open {
		// Open with write intent
		if cacheMode != vfscommon.CacheModeOff {
			fd, err = file.Open(os.O_WRONLY)
			if write {
				contents = "hello contents"
			}
		} else {
			// Can't write without O_TRUNC with CacheMode Off
			fd, err = file.Open(os.O_WRONLY | os.O_TRUNC)
			if write {
				contents = "hello"
			} else {
				contents = ""
			}
		}
		require.NoError(t, err)

		// Write some data
		if write {
			_, err = fd.WriteString("hello")
			require.NoError(t, err)
		}
	}

	err = file.SetModTime(t2)
	require.NoError(t, err)

	if open {
		require.NoError(t, fd.Close())
		vfs.WaitForWriters(waitForWritersDelay)
	}

	file1 = fstest.NewItem(file1.Path, contents, t2)
	r.CheckRemoteItems(t, file1)

	vfs.Opt.ReadOnly = true
	err = file.SetModTime(t2)
	assert.Equal(t, EROFS, err)
}

// Test various combinations of setting mod times with and
// without the cache and with and without opening or writing
// to the file.
//
// Each of these tests a different path through the VFS code.
func TestFileSetModTime(t *testing.T) {
	for _, cacheMode := range []vfscommon.CacheMode{vfscommon.CacheModeOff, vfscommon.CacheModeFull} {
		for _, open := range []bool{false, true} {
			for _, write := range []bool{false, true} {
				if write && !open {
					continue
				}
				t.Run(fmt.Sprintf("cache=%v,open=%v,write=%v", cacheMode, open, write), func(t *testing.T) {
					testFileSetModTime(t, cacheMode, open, write)
				})
			}
		}
	}
}

// Touching a closed, fully cached file must keep its cached data: the
// remote modtime change it makes is not a change to the content.
func TestFileSetModTimeKeepsCache(t *testing.T) {
	_, vfs, file, _ := fileCreate(t, vfscommon.CacheModeFull)
	fileCheckContents(t, file)
	whole := ranges.Range{Pos: 0, Size: int64(len("file1 contents"))}
	item := vfs.cache.Item(file.Path())
	require.True(t, item.HasRange(whole))

	require.NoError(t, file.SetModTime(t2))

	require.NoError(t, item.Open(file.getObject()))
	defer func() { require.NoError(t, item.Close(nil)) }()
	assert.True(t, item.HasRange(whole), "touch discarded the cached data")
}

func fileCheckContents(t *testing.T, file *File) {
	fd, err := file.Open(os.O_RDONLY)
	require.NoError(t, err)

	contents, err := io.ReadAll(fd)
	require.NoError(t, err)
	assert.Equal(t, "file1 contents", string(contents))

	require.NoError(t, fd.Close())
}

func TestFileOpenRead(t *testing.T) {
	_, _, file, _ := fileCreate(t, vfscommon.CacheModeOff)

	fileCheckContents(t, file)
}

func TestFileOpenReadUnknownSize(t *testing.T) {
	var (
		contents = []byte("file contents")
		remote   = "file.txt"
		ctx      = context.Background()
	)

	// create a mock object which returns size -1
	o := mockobject.New(remote).WithContent(contents, mockobject.SeekModeNone)
	o.SetUnknownSize(true)
	assert.Equal(t, int64(-1), o.Size())

	// add it to a mock fs
	fMock, err := mockfs.NewFs(context.Background(), "test", "root", nil)
	require.NoError(t, err)
	f := fMock.(*mockfs.Fs)
	f.AddObject(o)
	testObj, err := f.NewObject(ctx, remote)
	require.NoError(t, err)
	assert.Equal(t, int64(-1), testObj.Size())

	// create a VFS from that mockfs
	vfs := New(context.Background(), f, nil)
	defer cleanupVFS(t, vfs)

	// find the file
	node, err := vfs.Stat(remote)
	require.NoError(t, err)
	require.True(t, node.IsFile())
	file := node.(*File)

	// open it
	fd, err := file.openRead()
	require.NoError(t, err)
	assert.Equal(t, int64(0), fd.Size())

	// check the contents are not empty even though size is empty
	gotContents, err := io.ReadAll(fd)
	require.NoError(t, err)
	assert.Equal(t, contents, gotContents)
	t.Logf("gotContents = %q", gotContents)

	// check that file size has been updated
	assert.Equal(t, int64(len(contents)), fd.Size())

	require.NoError(t, fd.Close())
}

func TestFileOpenReadUnknownSizeCacheModes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cacheMode vfscommon.CacheMode
		openFlags int
		contents  []byte
	}{
		{
			name:      "CacheModeFull/NonEmpty",
			cacheMode: vfscommon.CacheModeFull,
			openFlags: os.O_RDONLY,
			contents:  []byte("unknown length file contents in full cache mode"),
		},
		{
			name:      "CacheModeFull/Empty",
			cacheMode: vfscommon.CacheModeFull,
			openFlags: os.O_RDONLY,
			contents:  []byte{},
		},
		{
			name:      "CacheModeWrites/RDWR",
			cacheMode: vfscommon.CacheModeWrites,
			openFlags: os.O_RDWR,
			contents:  []byte("unknown length file contents in writes cache mode"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const remote = "unknown.txt"
			ctx := context.Background()

			o := mockobject.New(remote).WithContent(tc.contents, mockobject.SeekModeNone)
			o.SetUnknownSize(true)
			require.Equal(t, int64(-1), o.Size())

			fMock, err := mockfs.NewFs(ctx, "test", t.TempDir(), nil)
			require.NoError(t, err)
			f := fMock.(*mockfs.Fs)
			f.AddObject(o)

			opt := vfscommon.Opt
			opt.CacheMode = tc.cacheMode
			opt.CachePollInterval = 0
			opt.WriteBack = 0
			opt.HandleCaching = 0
			v := New(ctx, f, &opt)
			defer cleanupVFS(t, v)

			node, err := v.Stat(remote)
			require.NoError(t, err)
			require.True(t, node.IsFile())
			file := node.(*File)
			assert.Equal(t, int64(0), file.Size())

			fd, err := file.Open(tc.openFlags)
			require.NoError(t, err)
			rwfh, ok := fd.(*RWFileHandle)
			require.True(t, ok)
			assert.Equal(t, int64(0), rwfh.Size())

			gotContents, err := io.ReadAll(fd)
			require.NoError(t, err)
			assert.Equal(t, tc.contents, gotContents)

			// Size on both handle and file node should now reflect real length
			assert.Equal(t, int64(len(tc.contents)), rwfh.Size())
			assert.Equal(t, int64(len(tc.contents)), file.Size())

			// Seek from end should use real length
			endOff, err := fd.Seek(0, io.SeekEnd)
			require.NoError(t, err)
			assert.Equal(t, int64(len(tc.contents)), endOff)

			require.NoError(t, fd.Close())

			// Reopening must still return full contents and real size
			fd2, err := file.Open(os.O_RDONLY)
			require.NoError(t, err)
			rwfh2, ok := fd2.(*RWFileHandle)
			require.True(t, ok)
			gotContents2, err := io.ReadAll(fd2)
			require.NoError(t, err)
			assert.Equal(t, tc.contents, gotContents2)
			assert.Equal(t, int64(len(tc.contents)), rwfh2.Size())
			require.NoError(t, fd2.Close())
		})
	}
}

func TestFileOpenWrite(t *testing.T) {
	_, vfs, file, _ := fileCreate(t, vfscommon.CacheModeOff)

	fd, err := file.openWrite(os.O_WRONLY | os.O_TRUNC)
	require.NoError(t, err)

	newContents := []byte("this is some new contents")
	n, err := fd.Write(newContents)
	require.NoError(t, err)
	assert.Equal(t, len(newContents), n)
	require.NoError(t, fd.Close())

	assert.Equal(t, int64(25), file.Size())

	vfs.Opt.ReadOnly = true
	_, err = file.openWrite(os.O_WRONLY | os.O_TRUNC)
	assert.Equal(t, EROFS, err)
}

func TestFileRemove(t *testing.T) {
	r, vfs, file, _ := fileCreate(t, vfscommon.CacheModeOff)

	err := file.Remove()
	require.NoError(t, err)

	r.CheckRemoteItems(t)

	vfs.Opt.ReadOnly = true
	err = file.Remove()
	assert.Equal(t, EROFS, err)
}

// TestFileRemoveGone checks that removing a file which has already gone from
// the backend behind the VFS's back succeeds and drops it from the directory
// listing, so the directory can be removed in turn.
func TestFileRemoveGone(t *testing.T) {
	r, vfs, file, _ := fileCreate(t, vfscommon.CacheModeOff)

	obj, err := r.Fremote.NewObject(context.Background(), "dir/file1")
	require.NoError(t, err)
	require.NoError(t, obj.Remove(context.Background()))
	r.CheckRemoteItems(t)

	err = file.Remove()
	if err != nil && !errors.Is(err, fs.ErrorObjectNotFound) && !errors.Is(err, os.ErrNotExist) {
		t.Skipf("backend doesn't report removing a missing object as not found: %v", err)
	}
	require.NoError(t, err)

	node, err := vfs.Stat("dir")
	require.NoError(t, err)
	dir := node.(*Dir)
	nodes, err := dir.ReadDirAll()
	require.NoError(t, err)
	assert.Empty(t, nodes)
	// A backend without empty directories dropped this one with its last object.
	if r.Fremote.Features().CanHaveEmptyDirectories {
		require.NoError(t, dir.Remove())
	}
}

func TestFileRemoveAll(t *testing.T) {
	r, vfs, file, _ := fileCreate(t, vfscommon.CacheModeOff)

	err := file.RemoveAll()
	require.NoError(t, err)

	r.CheckRemoteItems(t)

	vfs.Opt.ReadOnly = true
	err = file.RemoveAll()
	assert.Equal(t, EROFS, err)
}

func TestFileOpen(t *testing.T) {
	_, _, file, _ := fileCreate(t, vfscommon.CacheModeOff)

	fd, err := file.Open(os.O_RDONLY)
	require.NoError(t, err)
	_, ok := fd.(*ReadFileHandle)
	assert.True(t, ok)
	require.NoError(t, fd.Close())

	fd, err = file.Open(os.O_WRONLY)
	assert.NoError(t, err)
	_, ok = fd.(*WriteFileHandle)
	assert.True(t, ok)
	require.NoError(t, fd.Close())

	fd, err = file.Open(os.O_RDWR)
	assert.NoError(t, err)
	_, ok = fd.(*WriteFileHandle)
	assert.True(t, ok)
	require.NoError(t, fd.Close())

	_, err = file.Open(3)
	assert.Equal(t, EPERM, err)
}

func testFileRename(t *testing.T, mode vfscommon.CacheMode, inCache bool, forceCache bool) {
	r, vfs, file, item := fileCreate(t, mode)

	if !operations.CanServerSideMove(r.Fremote) {
		t.Skip("skip as can't rename files")
	}

	rootDir, err := vfs.Root()
	require.NoError(t, err)

	// force the file into the cache if required
	if forceCache {
		// write the file with read and write
		fd, err := file.Open(os.O_RDWR | os.O_CREATE | os.O_TRUNC)
		require.NoError(t, err)

		n, err := fd.Write([]byte("file1 contents"))
		require.NoError(t, err)
		require.Equal(t, 14, n)

		require.NoError(t, file.SetModTime(item.ModTime))

		err = fd.Close()
		require.NoError(t, err)
	}
	vfs.WaitForWriters(waitForWritersDelay)

	// check file in cache
	if inCache {
		// read contents to get file in cache
		fileCheckContents(t, file)
		assert.True(t, vfs.cache.Exists(item.Path))
	}

	dir := file.Dir()

	// start with "dir/file1"
	r.CheckRemoteItems(t, item)

	// rename file to "newLeaf"
	err = dir.Rename("file1", "newLeaf", rootDir)
	require.NoError(t, err)

	item.Path = "newLeaf"
	r.CheckRemoteItems(t, item)

	// check file in cache (rename through the cache is async on
	// some platforms, so poll briefly)
	if inCache {
		assert.Eventually(t, func() bool { return vfs.cache.Exists(item.Path) }, 10*time.Second, 10*time.Millisecond)
	}

	// check file exists in the vfs layer at its new name
	_, err = vfs.Stat("newLeaf")
	require.NoError(t, err)

	// rename it back to "dir/file1"
	err = rootDir.Rename("newLeaf", "file1", dir)
	require.NoError(t, err)

	item.Path = "dir/file1"
	r.CheckRemoteItems(t, item)

	// check file in cache (poll briefly, see above)
	if inCache {
		assert.Eventually(t, func() bool { return vfs.cache.Exists(item.Path) }, 10*time.Second, 10*time.Millisecond)
	}

	// now try renaming it with the file open
	// first open it and write to it but don't close it
	fd, err := file.Open(os.O_WRONLY | os.O_TRUNC)
	require.NoError(t, err)
	newContents := []byte("this is some new contents")
	_, err = fd.Write(newContents)
	require.NoError(t, err)

	// rename file to "newLeaf"
	err = dir.Rename("file1", "newLeaf", rootDir)
	require.NoError(t, err)
	newItem := fstest.NewItem("newLeaf", string(newContents), item.ModTime)

	// check file has been renamed immediately in the cache
	if inCache {
		assert.True(t, vfs.cache.Exists("newLeaf"))
	}

	// check file exists in the vfs layer at its new name
	_, err = vfs.Stat("newLeaf")
	require.NoError(t, err)

	// Close the file
	require.NoError(t, fd.Close())

	// Check file has now been renamed on the remote
	item.Path = "newLeaf"
	vfs.WaitForWriters(waitForWritersDelay)
	fstest.CheckListingWithPrecision(t, r.Fremote, []fstest.Item{newItem}, nil, fs.ModTimeNotSupported)
}

func TestFileRename(t *testing.T) {
	for _, test := range []struct {
		mode       vfscommon.CacheMode
		inCache    bool
		forceCache bool
	}{
		{mode: vfscommon.CacheModeOff, inCache: false},
		{mode: vfscommon.CacheModeMinimal, inCache: false},
		{mode: vfscommon.CacheModeMinimal, inCache: true, forceCache: true},
		{mode: vfscommon.CacheModeWrites, inCache: false},
		{mode: vfscommon.CacheModeWrites, inCache: true, forceCache: true},
		{mode: vfscommon.CacheModeFull, inCache: true},
	} {
		t.Run(fmt.Sprintf("%v,forceCache=%v", test.mode, test.forceCache), func(t *testing.T) {
			testFileRename(t, test.mode, test.inCache, test.forceCache)
		})
	}
}

// Check a file's path can be read while its parent directory is being renamed.
//
// This relies on the race detector to notice unsynchronized access.
func TestFileRenameDirConcurrent(t *testing.T) {
	_, _, file, _ := fileCreate(t, vfscommon.CacheModeOff)

	const iterations = 1000
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range iterations {
			file.renameDir("dir2")
			file.renameDir("dir")
		}
	}()
	for range iterations {
		assert.Contains(t, []string{"dir/file1", "dir2/file1"}, file.Path())
	}
	wg.Wait()

	assert.Equal(t, "dir/file1", file.Path())
}

func TestFileStructSize(t *testing.T) {
	t.Logf("File struct has size %d bytes", unsafe.Sizeof(File{}))
}

// A file being uploaded without a cache has no hash until the upload finishes
func TestFileHashUploading(t *testing.T) {
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeOff
	_, vfs := newTestVFSOpt(t, &opt)

	fd, err := vfs.OpenFile("file1", os.O_WRONLY|os.O_CREATE, 0777)
	require.NoError(t, err)
	_, err = fd.WriteString("data")
	require.NoError(t, err)

	node, err := vfs.Stat("file1")
	require.NoError(t, err)
	start := time.Now()
	_, err = node.(*File).Hash(context.Background(), hash.MD5)
	assert.ErrorIs(t, err, ENOENT)
	assert.Less(t, time.Since(start), 2*time.Second, "Hash should not wait for the upload")

	require.NoError(t, fd.Close())
}

func TestFileRenameErrorRollback(t *testing.T) {
	_, _, file, _ := fileCreate(t, vfscommon.CacheModeOff)
	dir := file.Dir()

	// Create a destination directory to cause a rename collision
	_, err := dir.Mkdir("dest_dir")
	require.NoError(t, err)

	// Keep track of the original state
	originalName := file.Name()
	originalPath := file.Path()

	// Rename should fail and error out
	err = dir.Rename(originalName, "dest_dir", dir)
	require.Error(t, err)

	// Verify that the file's internal state rolled back
	assert.Equal(t, originalName, file.Name())
	assert.Equal(t, originalPath, file.Path())
}

// A FUSE lookup and the open which follows it are separate requests, so
// another process can unlink the name in between and the open then arrives on
// the removed node. That open must not put the removed file back into the
// directory, or the name is stuck pointing at a deleted object.
func TestFileOpenAfterRemove(t *testing.T) {
	r, vfs, oldFile, _ := fileCreate(t, vfscommon.CacheModeFull)
	ctx := context.Background()

	require.NoError(t, oldFile.Remove())

	fd, err := oldFile.Open(os.O_RDONLY)
	if err == nil {
		_, _ = io.ReadAll(fd)
		_ = fd.Close()
	}

	_, err = vfs.Stat("dir/file1")
	assert.Equal(t, ENOENT, err, "removed file came back into the directory")

	// The name can be used again and the new contents get uploaded
	require.NoError(t, vfs.WriteFile("dir/file1", []byte("new contents"), 0600))
	vfs.WaitForWriters(waitForWritersDelay)

	got, err := vfs.ReadFile("dir/file1")
	require.NoError(t, err)
	assert.Equal(t, "new contents", string(got))

	o, err := r.Fremote.NewObject(ctx, "dir/file1")
	require.NoError(t, err)
	in, err := o.Open(ctx)
	require.NoError(t, err)
	remote, err := io.ReadAll(in)
	require.NoError(t, err)
	require.NoError(t, in.Close())
	assert.Equal(t, "new contents", string(remote))
}

// A handle opened before the remove which is first read after it must not
// put the removed file back into the directory either.
func TestFileReadAfterRemove(t *testing.T) {
	_, vfs, oldFile, _ := fileCreate(t, vfscommon.CacheModeFull)

	fd, err := oldFile.Open(os.O_RDONLY)
	require.NoError(t, err)

	require.NoError(t, oldFile.Remove())

	_, err = io.ReadAll(fd)
	assert.Equal(t, ENOENT, err)
	_ = fd.Close()

	_, err = vfs.Stat("dir/file1")
	assert.Equal(t, ENOENT, err, "removed file came back into the directory")
}

// The same for a --links symlink which is replaced by unlink then symlink.
//
// A program which tests the link before replacing it gets EIO from the
// resurrected link, skips the unlink and then gets EEXIST from symlink, so
// the link stays broken.
func TestFileSymlinkOpenAfterRemove(t *testing.T) {
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	opt.WriteBack = writeBackDelay
	opt.Links = true
	r, vfs := newTestVFSOpt(t, &opt)
	ctx := context.Background()

	require.NoError(t, vfs.Mkdir("dir", 0777))
	require.NoError(t, vfs.Symlink("old-target", "dir/link"))
	vfs.WaitForWriters(waitForWritersDelay)

	node, err := vfs.Stat("dir/link")
	require.NoError(t, err)
	oldLink := node.(*File)

	require.NoError(t, oldLink.Remove())

	fd, err := oldLink.Open(os.O_RDONLY | o_SYMLINK)
	if err == nil {
		_, _ = io.ReadAll(fd)
		_ = fd.Close()
	}

	_, err = vfs.Stat("dir/link")
	assert.Equal(t, ENOENT, err, "removed link came back into the directory")

	require.NoError(t, vfs.Symlink("new-target", "dir/link"))
	vfs.WaitForWriters(waitForWritersDelay)

	target, err := vfs.Readlink("dir/link")
	require.NoError(t, err)
	assert.Equal(t, "new-target", target)

	o, err := r.Fremote.NewObject(ctx, "dir/link"+fs.LinkSuffix)
	require.NoError(t, err)
	in, err := o.Open(ctx)
	require.NoError(t, err)
	remote, err := io.ReadAll(in)
	require.NoError(t, err)
	require.NoError(t, in.Close())
	assert.Equal(t, "new-target", string(remote))
}

// O_CREATE must resolve the name again after unlink, so the new contents
// belong to a new File instead of reviving the removed node.
func TestFileCreateAfterRemove(t *testing.T) {
	for _, mode := range []vfscommon.CacheMode{vfscommon.CacheModeOff, vfscommon.CacheModeMinimal, vfscommon.CacheModeWrites, vfscommon.CacheModeFull} {
		t.Run(mode.String(), func(t *testing.T) {
			_, vfs, oldFile, _ := fileCreate(t, mode)
			require.NoError(t, vfs.Remove("dir/file1"))
			fd, err := oldFile.Open(os.O_WRONLY | os.O_CREATE | os.O_TRUNC)
			require.NoError(t, err)
			_, err = fd.Write([]byte("new"))
			require.NoError(t, err)
			require.NoError(t, fd.Close())
			vfs.WaitForWriters(waitForWritersDelay)
			got, err := vfs.ReadFile("dir/file1")
			require.NoError(t, err)
			assert.Equal(t, "new", string(got))
		})
	}
}

// The same for a file which hasn't been uploaded yet, so has no object.
// Reading it must fail rather than return no data.
func TestFileReadAfterRemoveNotUploaded(t *testing.T) {
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	opt.WriteBack = fs.Duration(time.Hour)
	_, vfs := newTestVFSOpt(t, &opt)

	require.NoError(t, vfs.WriteFile("file1", []byte("file1 contents"), 0600))
	node, err := vfs.Stat("file1")
	require.NoError(t, err)
	oldFile := node.(*File)

	fd, err := oldFile.Open(os.O_RDONLY)
	require.NoError(t, err)

	require.NoError(t, oldFile.Remove())

	_, err = io.ReadAll(fd)
	assert.Equal(t, ENOENT, err)
	_ = fd.Close()

	_, err = vfs.Stat("file1")
	assert.Equal(t, ENOENT, err)
}

func TestFileOpenAfterFailedRemove(t *testing.T) {
	for _, handleCaching := range []fs.Duration{0, fs.Duration(time.Second)} {
		t.Run(fmt.Sprintf("HandleCaching=%v", handleCaching), func(t *testing.T) {
			r := fstest.NewRun(t)
			ctx := context.Background()
			opt := vfscommon.Opt
			opt.CacheMode = vfscommon.CacheModeFull
			opt.WriteBack = writeBackDelay
			opt.HandleCaching = handleCaching
			// A nonempty directory at the object's pathname makes deletion
			// fail consistently, including on Windows and when run as root.
			vfs := New(ctx, r.Flocal, &opt)
			t.Cleanup(func() { cleanupVFS(t, vfs) })
			r.WriteFile("dir/file1", "file1 contents", t1)
			_, err := vfs.ReadFile("dir/file1")
			require.NoError(t, err)
			node, err := vfs.Stat("dir/file1")
			require.NoError(t, err)
			fd, err := node.Open(os.O_RDWR)
			require.NoError(t, err)
			// Open the cache item before unlink, just as an application
			// retaining a writable descriptor across a failed unlink does.
			buf := make([]byte, 1)
			_, err = fd.ReadAt(buf, 0)
			require.NoError(t, err)
			dirPath := filepath.Join(r.LocalName, "dir")
			filePath := filepath.Join(dirPath, "file1")
			require.NoError(t, os.Rename(filePath, filePath+".saved"))
			require.NoError(t, os.Mkdir(filePath, 0700))
			require.NoError(t, os.WriteFile(filepath.Join(filePath, "keep"), nil, 0600))
			removeErr := node.DirEntry().(fs.Object).Remove(ctx)
			require.Error(t, removeErr)
			require.False(t, os.IsNotExist(removeErr))
			require.NotErrorIs(t, removeErr, fs.ErrorObjectNotFound)
			err = node.Remove()
			require.NoError(t, os.Remove(filepath.Join(filePath, "keep")))
			require.NoError(t, os.Remove(filePath))
			require.NoError(t, os.Rename(filePath+".saved", filePath))
			require.Error(t, err)

			_, err = fd.Write([]byte("new contents"))
			require.NoError(t, err)
			require.NoError(t, fd.Truncate(int64(len("new contents"))))
			require.NoError(t, fd.Close())
			vfs.WaitForWriters(waitForWritersDelay)
			got, err := os.ReadFile(filepath.Join(dirPath, "file1"))
			require.NoError(t, err)
			assert.Equal(t, "new contents", string(got))
			got, err = vfs.ReadFile("dir/file1")
			require.NoError(t, err)
			assert.Equal(t, "new contents", string(got))
		})
	}
}

// A failed unlink must leave queued edits available for their scheduled upload.
func TestFileWritebackAfterFailedRemove(t *testing.T) {
	r := fstest.NewRun(t)
	ctx := context.Background()
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	opt.WriteBack = fs.Duration(time.Hour)
	vfs := New(ctx, r.Flocal, &opt)
	t.Cleanup(func() { cleanupVFS(t, vfs) })
	r.WriteFile("dir/file1", "file1 contents", t1)
	require.NoError(t, vfs.WriteFile("dir/file1", []byte("queued contents"), 0600))
	node, err := vfs.Stat("dir/file1")
	require.NoError(t, err)
	queued := vfs.cache.Queue()["queue"].([]writeback.QueueInfo)
	require.Len(t, queued, 1)

	dirPath := filepath.Join(r.LocalName, "dir")
	filePath := filepath.Join(dirPath, "file1")
	require.NoError(t, os.Rename(filePath, filePath+".saved"))
	require.NoError(t, os.Mkdir(filePath, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(filePath, "keep"), nil, 0600))
	removeErr := node.DirEntry().(fs.Object).Remove(ctx)
	require.Error(t, removeErr)
	require.False(t, os.IsNotExist(removeErr))
	require.NotErrorIs(t, removeErr, fs.ErrorObjectNotFound)
	err = node.Remove()
	require.NoError(t, os.Remove(filepath.Join(filePath, "keep")))
	require.NoError(t, os.Remove(filePath))
	require.NoError(t, os.Rename(filePath+".saved", filePath))
	require.Error(t, err)

	restored := vfs.cache.Queue()["queue"].([]writeback.QueueInfo)
	require.Len(t, restored, 1)
	assert.Equal(t, queued[0].ID, restored[0].ID)
	require.NoError(t, vfs.cache.QueueSetExpiry(restored[0].ID, time.Now(), 0))
	vfs.WaitForWriters(waitForWritersDelay)
	got, err := os.ReadFile(filepath.Join(dirPath, "file1"))
	require.NoError(t, err)
	assert.Equal(t, "queued contents", string(got))
}

func TestFileSetModTimeAfterRemove(t *testing.T) {
	r := fstest.NewRun(t)
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	opt.WriteBack = fs.Duration(time.Hour)
	vfs := New(context.Background(), r.Flocal, &opt)
	t.Cleanup(func() { cleanupVFS(t, vfs) })
	r.WriteFile("file1", "old contents", t1)
	oldFile, err := vfs.Stat("file1")
	require.NoError(t, err)
	require.NoError(t, oldFile.Remove())
	require.NoError(t, vfs.WriteFile("file1", []byte("new contents"), 0600))
	newFile, err := vfs.Stat("file1")
	require.NoError(t, err)
	before := newFile.ModTime()
	require.NoError(t, oldFile.SetModTime(t1))
	assert.Equal(t, before, newFile.ModTime())
	// Remove the queued test file so cleanup need not wait for writeback.
	require.NoError(t, newFile.Remove())
}
