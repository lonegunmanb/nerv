package modfetch

import (
	"context"

	getter "github.com/hashicorp/go-getter/v2"
)

type RemoteFetcher interface {
	Fetch(ctx context.Context, src GitSource, dstDir string) (commitSHA string, err error)
}

type GoGetterFetcher struct{ client *getter.Client }

func NewGoGetterFetcher() *GoGetterFetcher {
	return &GoGetterFetcher{client: &getter.Client{Getters: []getter.Getter{&getter.GitGetter{}}}}
}

func (*GoGetterFetcher) Fetch(context.Context, GitSource, string) (string, error) {
	return "", errPending
}

type Installer struct{ Fetcher RemoteFetcher }

func (Installer) Install(context.Context, string, string, bool) (LockFile, error) {
	return LockFile{}, errPending
}
