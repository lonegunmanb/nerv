package local

import "context"

type SQLiteStateManager struct{}

func (*SQLiteStateManager) Get(context.Context, string, any) error {
	return errPendingImplementation
}

func (*SQLiteStateManager) Set(context.Context, string, any) error {
	return errPendingImplementation
}

func (*SQLiteStateManager) Contains(context.Context, string) (bool, error) {
	return false, errPendingImplementation
}

func (*SQLiteStateManager) Save(context.Context) error { return errPendingImplementation }

func (*SQLiteStateManager) Flush(context.Context) error { return errPendingImplementation }

func (*SQLiteStateManager) Remove(context.Context, string) error { return errPendingImplementation }
