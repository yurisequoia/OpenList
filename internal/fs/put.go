package fs

import (
	"context"
	"fmt"
	stdpath "path"
	"sync/atomic"
	"time"

	"github.com/OpenListTeam/OpenList/v4/pkg/utils"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/task"
	"github.com/OpenListTeam/OpenList/v4/internal/task_group"
	"github.com/OpenListTeam/tache"
	"github.com/pkg/errors"
)

type UploadTask struct {
	task.TaskExtension
	storage          driver.Driver
	dstDirActualPath string
	file             model.FileStreamer
	waiter           *uploadWaiter
}

type UploadOption func(*UploadTask)

// WaitForUpload makes PutAsTask return the storage result instead of just
// acknowledging the enqueue. Other callers keep their asynchronous behavior.
func WaitForUpload(t *UploadTask) {
	t.waiter = &uploadWaiter{result: make(chan error, 1)}
}

type uploadWaiter struct {
	claimed  atomic.Bool
	finished atomic.Bool
	cancel   context.CancelFunc
	result   chan error
}

// Use the manager's cancellation function directly on client disconnect.
// The worker owns the task state and may be changing it concurrently.
func (t *UploadTask) SetCancelFunc(cancel context.CancelFunc) {
	t.TaskExtension.SetCancelFunc(cancel)
	if t.waiter != nil {
		t.waiter.cancel = cancel
	}
}

func (t *UploadTask) wait(ctx context.Context) error {
	w := t.waiter
	select {
	case err := <-w.result:
		return err
	case <-ctx.Done():
		w.cancel()
	case <-t.CtxDone():
	}
	// tache skips Run and OnFailed when a queued task is canceled. Only
	// release the cache here if the worker hasn't taken ownership of it.
	if w.claimed.CompareAndSwap(false, true) {
		_ = t.file.Close()
		t.finish(context.Canceled)
	}
	// Keep the WebDAV lock until the running driver has stopped writing.
	return <-w.result
}

// op.Put closes its input on return. A waiting client must submit a new
// request to retry instead of reusing a released cache.
func (t *UploadTask) Retryable() bool { return t.waiter == nil }

func (t *UploadTask) GetName() string {
	return fmt.Sprintf("upload %s to [%s](%s)", t.file.GetName(), t.storage.GetStorage().MountPath, t.dstDirActualPath)
}

func (t *UploadTask) GetStatus() string {
	return "uploading"
}

func (t *UploadTask) Run() error {
	if t.waiter != nil && !t.waiter.claimed.CompareAndSwap(false, true) {
		return context.Canceled
	}
	t.ClearEndTime()
	t.SetStartTime(time.Now())
	defer func() { t.SetEndTime(time.Now()) }()
	return op.Put(context.WithValue(t.Ctx(), conf.SkipHookKey, struct{}{}), t.storage, t.dstDirActualPath, t.file, t.SetProgress)
}

func (t *UploadTask) OnSucceeded() {
	if t.waiter != nil {
		t.SetProgress(100)
	}
	t.finish(nil)
}

func (t *UploadTask) OnFailed() {
	t.finish(t.GetErr())
}

func (t *UploadTask) finish(err error) {
	if w := t.waiter; w != nil {
		// A cancellation can race with the worker starting. Account for this
		// upload only once, even if both paths call finish.
		if w.finished.Swap(true) {
			return
		}
		defer func() { w.result <- err }()
	}
	task_group.TransferCoordinator.Done(context.WithoutCancel(t.Ctx()), stdpath.Join(t.storage.GetStorage().MountPath, t.dstDirActualPath), err == nil)
}

func (t *UploadTask) SetRetry(retry int, maxRetry int) {
	t.TaskExtension.SetRetry(retry, maxRetry)
	if t.waiter == nil && retry == 0 &&
		(t.GetErr() == nil && t.GetState() != tache.StatePending) { // 手动重试
		task_group.TransferCoordinator.AddTask(stdpath.Join(t.storage.GetStorage().MountPath, t.dstDirActualPath), nil)
	}
}

var UploadTaskManager *tache.Manager[*UploadTask]

func putAsTask(ctx context.Context, dstDirPath string, file model.FileStreamer, opts ...UploadOption) (task.TaskExtensionInfo, error) {
	storage, dstDirActualPath, err := op.GetStorageAndActualPath(dstDirPath)
	if err != nil {
		return nil, errors.WithMessage(err, "failed get storage")
	}
	if storage.Config().NoUpload {
		return nil, errors.WithStack(errs.UploadNotSupported)
	}
	if file.NeedStore() {
		_, err := file.CacheFullAndWriter(nil, nil)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to create temp file")
		}
		//file.SetReader(tempFile)
		//file.SetTmpFile(tempFile)
	}
	taskCreator, _ := ctx.Value(conf.UserKey).(*model.User) // taskCreator is nil when convert failed
	t := &UploadTask{
		TaskExtension: task.TaskExtension{
			Creator: taskCreator,
			ApiUrl:  conf.GetApiUrl(ctx),
		},
		storage:          storage,
		dstDirActualPath: dstDirActualPath,
		file:             file,
	}
	t.SetTotalBytes(file.GetSize())
	for _, opt := range opts {
		opt(t)
	}
	if t.waiter != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	task_group.TransferCoordinator.AddTask(stdpath.Join(storage.GetStorage().MountPath, dstDirActualPath), nil)
	UploadTaskManager.Add(t)
	if t.waiter != nil {
		return t, t.wait(ctx)
	}
	return t, nil
}

// putDirect put the file and return after finish
func putDirectly(ctx context.Context, dstDirPath string, file model.FileStreamer, skipHook ...bool) error {
	storage, dstDirActualPath, err := op.GetStorageAndActualPath(dstDirPath)
	if err != nil {
		_ = file.Close()
		return errors.WithMessage(err, "failed get storage")
	}
	if storage.Config().NoUpload {
		_ = file.Close()
		return errors.WithStack(errs.UploadNotSupported)
	}
	if utils.IsBool(skipHook...) {
		ctx = context.WithValue(ctx, conf.SkipHookKey, struct{}{})
	}
	return op.Put(ctx, storage, dstDirActualPath, file, nil)
}

func getDirectUploadInfo(ctx context.Context, tool, dstDirPath, dstName string, fileSize int64, overwrite bool) (any, error) {
	storage, dstDirActualPath, err := op.GetStorageAndActualPath(dstDirPath)
	if err != nil {
		return nil, errors.WithMessage(err, "failed get storage")
	}
	return op.GetDirectUploadInfo(ctx, tool, storage, dstDirActualPath, dstName, fileSize, overwrite)
}
