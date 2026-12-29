package other

import (
	"sync"
	"time"
)

var lock sync.Mutex

func Now() time.Time {
	lock.Lock()
	defer lock.Unlock()
	return time.Now()
}
