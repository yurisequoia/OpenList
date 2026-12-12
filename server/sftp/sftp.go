package sftp

import (
	"errors"
	"os"

	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/OpenListTeam/OpenList/v4/server/ftp"
	"github.com/OpenListTeam/sftpd-openlist"
)

type DriverAdapter struct {
	FtpDriver *ftp.AferoAdapter
}

func (s *DriverAdapter) OpenFile(_ string, _ uint32, _ *sftpd.Attr) (sftpd.File, error) {
	// See also GetHandle
	return nil, errs.NotImplement
}

func (s *DriverAdapter) OpenDir(_ string) (sftpd.Dir, error) {
	// See also GetHandle
	return nil, errs.NotImplement
}

func (s *DriverAdapter) Remove(name string) error {
	return sftpError(s.FtpDriver.Remove(name))
}

func (s *DriverAdapter) Rename(old, new string, _ uint32) error {
	return sftpError(s.FtpDriver.Rename(old, new))
}

func (s *DriverAdapter) Mkdir(name string, attr *sftpd.Attr) error {
	return sftpError(s.FtpDriver.Mkdir(name, attr.Mode))
}

func (s *DriverAdapter) Rmdir(name string) error {
	return s.Remove(name)
}

func (s *DriverAdapter) Stat(name string, _ bool) (*sftpd.Attr, error) {
	stat, err := s.FtpDriver.Stat(name)
	if err != nil {
		return nil, sftpError(err)
	}
	return fileInfoToSftpAttr(stat), nil
}

// sftpd uses os.IsNotExist and os.IsPermission to select the SFTP status.
func sftpError(err error) error {
	if errs.IsObjectNotFound(err) || errors.Is(err, ftp.ErrStageMoved) {
		return os.ErrNotExist
	}
	if errors.Is(err, errs.PermissionDenied) {
		return os.ErrPermission
	}
	return err
}

func (s *DriverAdapter) SetStat(name string, attr *sftpd.Attr) error {
	if attr == nil || attr.Flags != sftpd.ATTR_TIME {
		return errs.NotSupport
	}
	return sftpError(s.FtpDriver.Chtimes(name, attr.ATime, attr.MTime))
}

func (s *DriverAdapter) ReadLink(_ string) (string, error) {
	return "", errs.NotSupport
}

func (s *DriverAdapter) CreateLink(_, _ string, _ uint32) error {
	return errs.NotSupport
}

func (s *DriverAdapter) RealPath(path string) (string, error) {
	return utils.FixAndCleanPath(path), nil
}

func (s *DriverAdapter) GetHandle(name string, flags uint32, _ *sftpd.Attr, offset uint64) (sftpd.FileTransfer, error) {
	handle, err := s.FtpDriver.GetHandle(name, sftpFlagToOpenMode(flags), int64(offset))
	if upload, ok := handle.(*ftp.FileUploadProxy); ok && upload != nil {
		upload.WaitForModTime = true
	}
	return handle, sftpError(err)
}

func (s *DriverAdapter) ReadDir(name string) ([]sftpd.NamedAttr, error) {
	dir, err := s.FtpDriver.ReadDir(name)
	if err != nil {
		return nil, sftpError(err)
	}
	ret := make([]sftpd.NamedAttr, len(dir))
	for i, d := range dir {
		ret[i] = *fileInfoToSftpNamedAttr(d)
	}
	return ret, nil
}

// From leffss/sftpd
func sftpFlagToOpenMode(flags uint32) int {
	mode := 0
	if (flags & SSH_FXF_READ) != 0 {
		mode |= os.O_RDONLY
	}
	if (flags & SSH_FXF_WRITE) != 0 {
		mode |= os.O_WRONLY
	}
	if (flags & SSH_FXF_APPEND) != 0 {
		mode |= os.O_APPEND
	}
	if (flags & SSH_FXF_CREAT) != 0 {
		mode |= os.O_CREATE
	}
	if (flags & SSH_FXF_TRUNC) != 0 {
		mode |= os.O_TRUNC
	}
	if (flags & SSH_FXF_EXCL) != 0 {
		mode |= os.O_EXCL
	}
	return mode
}

func fileInfoToSftpAttr(stat os.FileInfo) *sftpd.Attr {
	ret := &sftpd.Attr{}
	ret.Flags |= sftpd.ATTR_SIZE
	ret.Size = uint64(stat.Size())
	ret.Flags |= sftpd.ATTR_MODE
	ret.Mode = stat.Mode()
	ret.Flags |= sftpd.ATTR_TIME
	ret.MTime = stat.ModTime()
	if obj, ok := stat.Sys().(model.Obj); ok {
		ret.ATime = obj.CreateTime()
	} else {
		// Staged uploads use os.Stat, which has no portable access time.
		ret.ATime = ret.MTime
	}
	return ret
}

func fileInfoToSftpNamedAttr(stat os.FileInfo) *sftpd.NamedAttr {
	return &sftpd.NamedAttr{
		Name: stat.Name(),
		Attr: *fileInfoToSftpAttr(stat),
	}
}
