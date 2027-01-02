package union

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/union/upstream"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/cache"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fs/operations"
	rclonesync "github.com/rclone/rclone/fs/sync"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/fstest/fstests"
	"github.com/rclone/rclone/lib/random"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// MakeTestDirs makes directories in /tmp for testing
func MakeTestDirs(t *testing.T, n int) (dirs []string) {
	for i := 1; i <= n; i++ {
		dir := t.TempDir()
		dirs = append(dirs, dir)
	}
	return dirs
}

func (f *Fs) TestInternalReadOnly(t *testing.T) {
	if f.name != "TestUnionRO" {
		t.Skip("Only on RO union")
	}
	dir := "TestInternalReadOnly"
	ctx := context.Background()
	rofs := f.upstreams[len(f.upstreams)-1]
	assert.False(t, rofs.IsWritable())

	// Put a file onto the read only fs
	contents := random.String(50)
	file1 := fstest.NewItem(dir+"/file.txt", contents, time.Now())
	obj1 := fstests.PutTestContents(ctx, t, rofs, &file1, contents, true)

	// Check read from readonly fs via union
	o, err := f.NewObject(ctx, file1.Path)
	require.NoError(t, err)
	assert.Equal(t, int64(50), o.Size())

	// Now call Update on the union Object with new data
	contents2 := random.String(100)
	file2 := fstest.NewItem(dir+"/file.txt", contents2, time.Now())
	in := bytes.NewBufferString(contents2)
	src := object.NewStaticObjectInfo(file2.Path, file2.ModTime, file2.Size, true, nil, nil)
	err = o.Update(ctx, in, src)
	require.NoError(t, err)
	assert.Equal(t, int64(100), o.Size())

	// Check we read the new object via the union
	o, err = f.NewObject(ctx, file1.Path)
	require.NoError(t, err)
	assert.Equal(t, int64(100), o.Size())

	// Remove the object
	assert.NoError(t, o.Remove(ctx))

	// Check we read the old object in the read only layer now
	o, err = f.NewObject(ctx, file1.Path)
	require.NoError(t, err)
	assert.Equal(t, int64(50), o.Size())

	// Remove file and dir from read only fs
	assert.NoError(t, obj1.Remove(ctx))
	assert.NoError(t, rofs.Rmdir(ctx, dir))
}

func (f *Fs) InternalTest(t *testing.T) {
	t.Run("ReadOnly", f.TestInternalReadOnly)
}

var _ fstests.InternalTester = (*Fs)(nil)

// Check the lno and lus policies work with upstreams which don't
// report their usage when usage_by_listing is set
func TestUsageByListing(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	ctx := context.Background()

	// :memory: doesn't support About so the usage must be found by listing
	buckets := []string{"usagebylisting1", "usagebylisting2", "usagebylisting3"}
	existing := []int{3, 1, 2}
	for i, bucket := range buckets {
		f, err := fs.NewFs(ctx, ":memory:"+bucket)
		require.NoError(t, err)
		for j := range existing[i] {
			contents := random.String(100)
			item := fstest.NewItem(fmt.Sprintf("existing/%d.txt", j), contents, time.Now())
			_ = fstests.PutTestContents(ctx, t, f, &item, contents, true)
		}
		t.Cleanup(func() {
			_ = operations.Purge(ctx, f, "")
		})
	}
	upstreams := ":memory:" + buckets[0] + " :memory:" + buckets[1] + " :memory:" + buckets[2]

	newUnion := func(t *testing.T, policy string) *Fs {
		fsString := fmt.Sprintf(":union,upstreams='%s',create_policy=%s,usage_by_listing=true:", upstreams, policy)
		f, err := fs.NewFs(ctx, fsString)
		require.NoError(t, err)
		return f.(*Fs)
	}
	numObjects := func(t *testing.T, f *Fs) (n []int64) {
		for _, u := range f.upstreams {
			numObj, err := u.GetNumObjects()
			require.NoError(t, err)
			n = append(n, numObj)
		}
		return n
	}

	t.Run("lno", func(t *testing.T) {
		f := newUnion(t, "lno")
		assert.Equal(t, []int64{3, 1, 2}, numObjects(t, f))

		// Putting 3 objects should even up the upstreams
		var objs []fs.Object
		for i := range 3 {
			contents := random.String(10)
			item := fstest.NewItem(fmt.Sprintf("new/%d.txt", i), contents, time.Now())
			objs = append(objs, fstests.PutTestContents(ctx, t, f, &item, contents, true))
		}
		assert.Equal(t, []int64{3, 3, 3}, numObjects(t, f))

		// Removing objects should be accounted
		for _, o := range objs {
			require.NoError(t, o.Remove(ctx))
		}
		assert.Equal(t, []int64{3, 1, 2}, numObjects(t, f))
	})

	t.Run("lus", func(t *testing.T) {
		f := newUnion(t, "lus")
		for i, u := range f.upstreams {
			used, err := u.GetUsedSpace()
			require.NoError(t, err)
			assert.Equal(t, int64(existing[i]*100), used)
		}

		// The new object should go to the upstream with least used space
		contents := random.String(1000)
		item := fstest.NewItem("new/big.txt", contents, time.Now())
		o := fstests.PutTestContents(ctx, t, f, &item, contents, true)
		assert.Equal(t, f.upstreams[1], o.(*Object).UnWrapUpstream().UpstreamFs())
		used, err := f.upstreams[1].GetUsedSpace()
		require.NoError(t, err)
		assert.Equal(t, int64(1100), used)
		require.NoError(t, o.Remove(ctx))
	})

	t.Run("Disabled", func(t *testing.T) {
		fsString := fmt.Sprintf(":union,upstreams='%s',create_policy=lno:", upstreams)
		f, err := fs.NewFs(ctx, fsString)
		require.NoError(t, err)
		_, err = f.(*Fs).upstreams[0].GetNumObjects()
		assert.ErrorIs(t, err, upstream.ErrUsageFieldNotSupported)
	})
}

// This specifically tests a union of local which can Move but not
// Copy and :memory: which can Copy but not Move to makes sure that
// the resulting union can Move
func TestMoveCopy(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	ctx := context.Background()
	dirs := MakeTestDirs(t, 1)
	fsString := fmt.Sprintf(":union,upstreams='%s :memory:bucket':", dirs[0])
	f, err := fs.NewFs(ctx, fsString)
	require.NoError(t, err)

	unionFs := f.(*Fs)
	fLocal := unionFs.upstreams[0].Fs
	fMemory := unionFs.upstreams[1].Fs

	if runtime.GOOS == "darwin" {
		// need to disable as this test specifically tests a local that can't Copy
		f.Features().Disable("Copy")
		fLocal.Features().Disable("Copy")
	}

	t.Run("Features", func(t *testing.T) {
		assert.NotNil(t, f.Features().Move)
		assert.Nil(t, f.Features().Copy)

		// Check underlying are as we are expect
		assert.NotNil(t, fLocal.Features().Move)
		assert.Nil(t, fLocal.Features().Copy)
		assert.Nil(t, fMemory.Features().Move)
		assert.NotNil(t, fMemory.Features().Copy)
	})

	// Put a file onto the local fs
	contentsLocal := random.String(50)
	fileLocal := fstest.NewItem("local.txt", contentsLocal, time.Now())
	_ = fstests.PutTestContents(ctx, t, fLocal, &fileLocal, contentsLocal, true)
	objLocal, err := f.NewObject(ctx, fileLocal.Path)
	require.NoError(t, err)

	// Put a file onto the memory fs
	contentsMemory := random.String(60)
	fileMemory := fstest.NewItem("memory.txt", contentsMemory, time.Now())
	_ = fstests.PutTestContents(ctx, t, fMemory, &fileMemory, contentsMemory, true)
	objMemory, err := f.NewObject(ctx, fileMemory.Path)
	require.NoError(t, err)

	fstest.CheckListing(t, f, []fstest.Item{fileLocal, fileMemory})

	t.Run("MoveLocal", func(t *testing.T) {
		fileLocal.Path = "local-renamed.txt"
		_, err := operations.Move(ctx, f, nil, fileLocal.Path, objLocal)
		require.NoError(t, err)
		fstest.CheckListing(t, f, []fstest.Item{fileLocal, fileMemory})

		// Check can retrieve object from union
		obj, err := f.NewObject(ctx, fileLocal.Path)
		require.NoError(t, err)
		assert.Equal(t, fileLocal.Size, obj.Size())

		// Check can retrieve object from underlying
		obj, err = fLocal.NewObject(ctx, fileLocal.Path)
		require.NoError(t, err)
		assert.Equal(t, fileLocal.Size, obj.Size())

		t.Run("MoveMemory", func(t *testing.T) {
			fileMemory.Path = "memory-renamed.txt"
			_, err := operations.Move(ctx, f, nil, fileMemory.Path, objMemory)
			require.NoError(t, err)
			fstest.CheckListing(t, f, []fstest.Item{fileLocal, fileMemory})

			// Check can retrieve object from union
			obj, err := f.NewObject(ctx, fileMemory.Path)
			require.NoError(t, err)
			assert.Equal(t, fileMemory.Size, obj.Size())

			// Check can retrieve object from underlying
			obj, err = fMemory.NewObject(ctx, fileMemory.Path)
			require.NoError(t, err)
			assert.Equal(t, fileMemory.Size, obj.Size())
		})
	})
}

// Test that overwriting a file which exists on both upstreams updates
// it on every writable upstream with the default policies.
func TestOverwriteExisting(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	ctx := context.Background()
	const oldContents, newContents = "v1", "version-2"
	for _, test := range []struct {
		tags    [2]string
		partial bool
	}{
		{tags: [2]string{"", ""}},
		{tags: [2]string{":nc", ""}},
		{tags: [2]string{":nc", ":ro"}},
		{tags: [2]string{"", ":ro"}, partial: true},
	} {
		t.Run("u1"+test.tags[0]+",u2"+test.tags[1], func(t *testing.T) {
			dirs := MakeTestDirs(t, 3)
			srcDir := dirs[2]
			for _, dir := range dirs[:2] {
				require.NoError(t, os.WriteFile(filepath.Join(dir, "file.txt"), []byte(oldContents), 0666))
			}
			require.NoError(t, os.WriteFile(filepath.Join(srcDir, "file.txt"), []byte(newContents), 0666))

			f, err := fs.NewFs(ctx, fmt.Sprintf(":union,upstreams='%s%s %s%s':", dirs[0], test.tags[0], dirs[1], test.tags[1]))
			require.NoError(t, err)
			assert.Equal(t, test.partial, f.Features().PartialUploads)

			fsrc, err := fs.NewFs(ctx, srcDir)
			require.NoError(t, err)
			src, err := fsrc.NewObject(ctx, "file.txt")
			require.NoError(t, err)
			dst, err := f.NewObject(ctx, "file.txt")
			require.NoError(t, err)
			_, err = operations.Copy(ctx, f, dst, "file.txt", src)
			require.NoError(t, err)

			for i, dir := range dirs[:2] {
				want := newContents
				if test.tags[i] == ":ro" {
					want = oldContents
				}
				got, err := os.ReadFile(filepath.Join(dir, "file.txt"))
				require.NoError(t, err)
				assert.Equal(t, want, string(got), "upstream %d", i)
			}

			obj, err := f.NewObject(ctx, "file.txt")
			require.NoError(t, err)
			assert.Equal(t, newContents, fstests.ReadObject(ctx, t, obj, -1))
		})
	}
}

// Purge must act on the upstreams which have the directory, not on
// those which have the root
func TestPurge(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	ctx := context.Background()
	dirs := MakeTestDirs(t, 2)
	// epmfs prefers the first upstream when choosing by the root
	f, err := fs.NewFs(ctx, fmt.Sprintf(":union,action_policy=epmfs,upstreams='%s %s':", dirs[0], dirs[1]))
	require.NoError(t, err)
	unionFs := f.(*Fs)

	// local can't Purge or report a fixed free space, so fake both
	for i, u := range unionFs.upstreams {
		u.Features().Purge = func(ctx context.Context, dir string) error {
			dirPath := filepath.Join(dirs[i], dir)
			if _, err := os.Stat(dirPath); err != nil {
				return fs.ErrorDirNotFound
			}
			return os.RemoveAll(dirPath)
		}
		free := int64(len(unionFs.upstreams) - i)
		u.RootFs.Features().About = func(ctx context.Context) (*fs.Usage, error) {
			return &fs.Usage{Free: &free}, nil
		}
	}

	purgeDir := filepath.Join(dirs[1], "dir")
	require.NoError(t, os.Mkdir(purgeDir, 0o777))

	require.NoError(t, unionFs.Purge(ctx, "dir"))
	assert.NoDirExists(t, purgeDir)

	assert.ErrorIs(t, unionFs.Purge(ctx, "dir"), fs.ErrorDirNotFound)
}

// TestCreateRoot checks that the root of a union pointing at the root
// of its upstreams can be made, and written to when the upstream roots
// don't exist yet, with every create policy
func TestCreateRoot(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	ctx := context.Background()
	for _, policy := range []string{"all", "epall", "epff", "eplfs", "eplno", "eplus", "epmfs", "eprand", "ff", "lfs", "lno", "lus", "mfs", "newest", "rand"} {
		t.Run(policy, func(t *testing.T) {
			dirs := MakeTestDirs(t, 2)
			fsString := fmt.Sprintf(":union,upstreams='%s %s',create_policy=%s:", dirs[0], dirs[1], policy)
			f, err := fs.NewFs(ctx, fsString)
			require.NoError(t, err)
			require.NoError(t, f.Mkdir(ctx, ""))

			fsString = fmt.Sprintf(":union,upstreams='%s/new %s/new',create_policy=%s:", dirs[0], dirs[1], policy)
			f, err = fs.NewFs(ctx, fsString)
			require.NoError(t, err)
			contents := random.String(50)
			item := fstest.NewItem("file.txt", contents, time.Now())
			in := bytes.NewBufferString(contents)
			src := object.NewStaticObjectInfo(item.Path, item.ModTime, item.Size, true, nil, nil)
			_, err = f.Put(ctx, in, src)
			require.NoError(t, err)
		})
	}
}

func TestFilePathKeepsAllUpstreams(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	ctx := context.Background()
	dirs := MakeTestDirs(t, 2)
	require.NoError(t, os.WriteFile(filepath.Join(dirs[0], "file"), []byte("file"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dirs[0], "first"), []byte("first"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dirs[1], "second"), []byte("second"), 0o600))

	cache.Clear()
	t.Cleanup(cache.Clear)
	fsString := fmt.Sprintf(":union,upstreams='%s %s':file", dirs[0], dirs[1])
	_, err := cache.Get(ctx, fsString)
	require.ErrorIs(t, err, fs.ErrorIsFile)
	f, err := cache.Get(ctx, ":union,upstreams='"+dirs[0]+" "+dirs[1]+"':")
	require.NoError(t, err)
	_, err = f.NewObject(ctx, "file")
	require.NoError(t, err)

	entries, err := f.List(ctx, "")
	require.NoError(t, err)
	names := make([]string, len(entries))
	for i, entry := range entries {
		names[i] = entry.Remote()
	}
	assert.ElementsMatch(t, []string{"file", "first", "second"}, names)
}

func TestDirMoveExistingDestination(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	const oldContents = "old contents"
	const newContents = "new source contents"

	for _, test := range []struct {
		name        string
		dstUpstream int
		srcUpstream int
		dstFile     bool
		checkStale  bool
	}{
		{name: "DestinationOnFirstUpstream", dstUpstream: 0, srcUpstream: 1, dstFile: true, checkStale: true},
		{name: "DestinationOnSecondUpstream", dstUpstream: 1, srcUpstream: 0, dstFile: true},
		{name: "EmptyDestinationOnFirstUpstream", dstUpstream: 0, srcUpstream: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			dirs := MakeTestDirs(t, 2)
			upstreams := fmt.Sprintf("%s %s", dirs[0], dirs[1])

			fRoot, err := fs.NewFs(ctx, fmt.Sprintf(":union,upstreams='%s':", upstreams))
			require.NoError(t, err)
			rootFs := fRoot.(*Fs)
			upstreamRoots := []string{
				rootFs.upstreams[0].RootFs.Root(),
				rootFs.upstreams[1].RootFs.Root(),
			}

			writeFile := func(upstream int, remote, contents string) {
				path := filepath.Join(upstreamRoots[upstream], remote)
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
				require.NoError(t, os.WriteFile(path, []byte(contents), 0o644))
			}
			if test.dstFile {
				writeFile(test.dstUpstream, "dst/f", oldContents)
			} else {
				require.NoError(t, os.MkdirAll(filepath.Join(upstreamRoots[test.dstUpstream], "dst"), 0o755))
			}
			writeFile(test.srcUpstream, "src/f", newContents)

			fsrc, err := fs.NewFs(ctx, fmt.Sprintf(":union,upstreams='%s':src", upstreams))
			require.NoError(t, err)
			fdst, err := fs.NewFs(ctx, fmt.Sprintf(":union,upstreams='%s':dst", upstreams))
			require.NoError(t, err)
			if test.dstFile {
				err = fdst.Features().DirMove(ctx, fsrc, "", "f")
				require.ErrorIs(t, err, fs.ErrorDirExists)
			}
			err = fdst.Features().DirMove(ctx, fsrc, "", "")
			require.ErrorIs(t, err, fs.ErrorDirExists)

			err = rclonesync.MoveDir(ctx, fdst, fsrc, false, false)
			require.NoError(t, err)

			obj, err := fdst.NewObject(ctx, "f")
			require.NoError(t, err)
			contents, err := operations.ReadFile(ctx, obj)
			require.NoError(t, err)
			assert.Equal(t, newContents, string(contents))

			if test.checkStale {
				for _, upstreamRoot := range upstreamRoots {
					contents, err := os.ReadFile(filepath.Join(upstreamRoot, "dst", "f"))
					if err == nil {
						assert.NotEqual(t, oldContents, string(contents))
					} else {
						require.ErrorIs(t, err, os.ErrNotExist)
					}
				}
			}
		})
	}

	t.Run("NoDestination", func(t *testing.T) {
		ctx := context.Background()
		dirs := MakeTestDirs(t, 2)
		upstreams := fmt.Sprintf("%s %s", dirs[0], dirs[1])
		require.NoError(t, os.MkdirAll(filepath.Join(dirs[0], "src"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dirs[0], "src", "f"), []byte(newContents), 0o644))

		fsrc, err := fs.NewFs(ctx, fmt.Sprintf(":union,upstreams='%s':src", upstreams))
		require.NoError(t, err)
		fdst, err := fs.NewFs(ctx, fmt.Sprintf(":union,upstreams='%s':dst", upstreams))
		require.NoError(t, err)

		err = fdst.Features().DirMove(ctx, fsrc, "", "")
		require.NoError(t, err)
		obj, err := fdst.NewObject(ctx, "f")
		require.NoError(t, err)
		contents, err := operations.ReadFile(ctx, obj)
		require.NoError(t, err)
		assert.Equal(t, newContents, string(contents))
	})
}

type dirMoveErrorFs struct {
	fs.Fs
	listErr        error
	objectErr      error
	newObjectCalls int
}

func (f *dirMoveErrorFs) List(context.Context, string) (fs.DirEntries, error) {
	return nil, f.listErr
}

func (f *dirMoveErrorFs) NewObject(context.Context, string) (fs.Object, error) {
	f.newObjectCalls++
	return nil, f.objectErr
}

func TestDirMoveListError(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	ctx := context.Background()
	dirs := MakeTestDirs(t, 2)
	require.NoError(t, os.MkdirAll(filepath.Join(dirs[0], "src"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dirs[0], "src", "f"), []byte("source"), 0o644))
	upstreams := fmt.Sprintf("%s %s", dirs[0], dirs[1])

	fsrc, err := fs.NewFs(ctx, fmt.Sprintf(":union,upstreams='%s':src", upstreams))
	require.NoError(t, err)
	fdst, err := fs.NewFs(ctx, fmt.Sprintf(":union,upstreams='%s':dst", upstreams))
	require.NoError(t, err)

	listErr := errors.New("destination list failed")
	objectErr := errors.New("destination object lookup failed")
	injected := &dirMoveErrorFs{
		Fs:        fdst.(*Fs).upstreams[0].Fs,
		listErr:   listErr,
		objectErr: objectErr,
	}
	fdst.(*Fs).upstreams[0].Fs = injected

	err = fdst.Features().DirMove(ctx, fsrc, "", "target")
	require.ErrorIs(t, err, listErr)
	assert.NotErrorIs(t, err, objectErr)
	assert.Equal(t, 1, injected.newObjectCalls)

	// With the root destination there is no file probe that could affect the result.
	err = fdst.Features().DirMove(ctx, fsrc, "", "")
	require.ErrorIs(t, err, listErr)
	assert.Equal(t, 1, injected.newObjectCalls)
	_, err = os.Stat(filepath.Join(dirs[0], "src", "f"))
	assert.NoError(t, err)
}

// TestHealWrites reproduces the scenario in issue #9647: with
// create_policy = all, if one upstream is missing a file (e.g. from a
// past partial failure), re-running the copy should repair it when
// heal_writes is set, but does not by default.
func TestHealWrites(t *testing.T) {
	if *fstest.RemoteName != "" {
		t.Skip("Skipping as -remote set")
	}
	ctx := context.Background()

	newUnion := func(t *testing.T, dirs []string, healWrites bool) (fs.Fs, string, string) {
		fsString := fmt.Sprintf(":union,upstreams='%s %s',create_policy=all,heal_writes=%v:", dirs[0], dirs[1], healWrites)
		f, err := fs.NewFs(ctx, fsString)
		require.NoError(t, err)
		return f, dirs[0], dirs[1]
	}

	t.Run("DefaultDoesNotHeal", func(t *testing.T) {
		dirs := MakeTestDirs(t, 2)
		f, u1, u2 := newUnion(t, dirs, false)

		contents := random.String(50)
		file := fstest.NewItem("file.txt", contents, time.Now())
		_ = fstests.PutTestContents(ctx, t, f, &file, contents, true)

		// Both upstreams should have the file after the initial put
		assert.FileExists(t, filepath.Join(u1, "file.txt"))
		assert.FileExists(t, filepath.Join(u2, "file.txt"))

		// Simulate a partial failure: the file goes missing on u1
		require.NoError(t, os.Remove(filepath.Join(u1, "file.txt")))

		// Re-running the same write via the union Object.Update should
		// only touch upstreams which already have the file
		o, err := f.NewObject(ctx, file.Path)
		require.NoError(t, err)
		newContents := random.String(60)
		in := bytes.NewBufferString(newContents)
		src := object.NewStaticObjectInfo(file.Path, time.Now(), int64(len(newContents)), true, nil, nil)
		require.NoError(t, o.Update(ctx, in, src))

		assert.NoFileExists(t, filepath.Join(u1, "file.txt"))
		assert.FileExists(t, filepath.Join(u2, "file.txt"))
	})

	t.Run("HealWritesRepairsMissingUpstream", func(t *testing.T) {
		dirs := MakeTestDirs(t, 2)
		f, u1, u2 := newUnion(t, dirs, true)

		contents := random.String(50)
		file := fstest.NewItem("file.txt", contents, time.Now())
		_ = fstests.PutTestContents(ctx, t, f, &file, contents, true)

		assert.FileExists(t, filepath.Join(u1, "file.txt"))
		assert.FileExists(t, filepath.Join(u2, "file.txt"))

		// Simulate a partial failure: the file goes missing on u1
		require.NoError(t, os.Remove(filepath.Join(u1, "file.txt")))

		o, err := f.NewObject(ctx, file.Path)
		require.NoError(t, err)
		newContents := random.String(60)
		in := bytes.NewBufferString(newContents)
		src := object.NewStaticObjectInfo(file.Path, time.Now(), int64(len(newContents)), true, nil, nil)
		require.NoError(t, o.Update(ctx, in, src))

		// heal_writes should have created the file on u1 as well as
		// updating it on u2
		assert.FileExists(t, filepath.Join(u1, "file.txt"))
		assert.FileExists(t, filepath.Join(u2, "file.txt"))

		b1, err := os.ReadFile(filepath.Join(u1, "file.txt"))
		require.NoError(t, err)
		b2, err := os.ReadFile(filepath.Join(u2, "file.txt"))
		require.NoError(t, err)
		assert.Equal(t, newContents, string(b1))
		assert.Equal(t, newContents, string(b2))

		// The union object itself should reflect the healed size
		assert.Equal(t, int64(len(newContents)), o.Size())
	})

	// With a narrowing action_policy such as epff, actionEntries only
	// returns a subset of the upstreams which actually hold the object.
	// heal_writes must compare against the object's full candidate list,
	// not that narrowed subset, or it will misclassify upstreams which
	// already have the file as missing and create duplicate candidates.
	t.Run("HealWritesDoesNotDuplicateWithNarrowingActionPolicy", func(t *testing.T) {
		dirs := MakeTestDirs(t, 2)
		fsString := fmt.Sprintf(":union,upstreams='%s %s',action_policy=epff,create_policy=all,heal_writes=true:", dirs[0], dirs[1])
		f, err := fs.NewFs(ctx, fsString)
		require.NoError(t, err)
		u1, u2 := dirs[0], dirs[1]

		contents := random.String(50)
		file := fstest.NewItem("file.txt", contents, time.Now())
		_ = fstests.PutTestContents(ctx, t, f, &file, contents, true)

		// Both upstreams genuinely have the file - nothing is missing
		assert.FileExists(t, filepath.Join(u1, "file.txt"))
		assert.FileExists(t, filepath.Join(u2, "file.txt"))

		o, err := f.NewObject(ctx, file.Path)
		require.NoError(t, err)
		uo := o.(*Object)
		require.Len(t, uo.candidates(), 2)

		// epff always selects the same (first) upstream for update, so the
		// other upstream's content is expected to go stale - that's the
		// policy working as intended, not something heal_writes should
		// override since the file isn't missing there, just outdated
		u2Before, err := os.ReadFile(filepath.Join(u2, "file.txt"))
		require.NoError(t, err)

		for i := range 3 {
			newContents := random.String(60 + i)
			in := bytes.NewBufferString(newContents)
			src := object.NewStaticObjectInfo(file.Path, time.Now(), int64(len(newContents)), true, nil, nil)
			require.NoError(t, uo.Update(ctx, in, src))

			// The candidate list must not grow: nothing was missing, so
			// epff's single action candidate must not be treated as the
			// full set and cause the other upstream to be re-created
			assert.Len(t, uo.candidates(), 2, "candidate list should not grow on update %d", i)

			b1, err := os.ReadFile(filepath.Join(u1, "file.txt"))
			require.NoError(t, err)
			assert.Equal(t, newContents, string(b1))
		}

		// u2 was never missing, so heal_writes must not have touched it
		u2After, err := os.ReadFile(filepath.Join(u2, "file.txt"))
		require.NoError(t, err)
		assert.Equal(t, string(u2Before), string(u2After))
	})
}
