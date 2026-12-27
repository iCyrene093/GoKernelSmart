//go:build android && !cmfa

package sing_tun

import (
	"errors"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/process"
	"github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/constant/features"
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/sing-tun"
)

type packageManagerCallback struct{}

func (cb *packageManagerCallback) OnPackagesUpdated(packageCount int, sharedCount int) {}

func newPackageManager() (tun.PackageManager, error) {
	packageManager, err := tun.NewPackageManager(tun.PackageManagerOptions{
		Callback: &packageManagerCallback{},
		Logger:   log.SingLogger,
	})
	if err != nil {
		return nil, err
	}
	err = packageManager.Start()
	if err != nil {
		return nil, err
	}
	return packageManager, nil
}

// packageManagerRetry limits the attempts, a lookup is made for every connection.
const packageManagerRetry = 5 * time.Second

var (
	pmMutex  sync.Mutex
	globalPM tun.PackageManager
	pmErr    error
	pmTried  time.Time
)

// getPackageManager tries again after a failure. The list of packages may not be readable
// yet when this process is started at boot.
func getPackageManager() (tun.PackageManager, error) {
	pmMutex.Lock()
	defer pmMutex.Unlock()
	if globalPM != nil {
		return globalPM, nil
	}
	if pmErr == nil || time.Since(pmTried) >= packageManagerRetry {
		packageManager, err := newPackageManager()
		pmErr, pmTried = err, time.Now()
		if err == nil {
			globalPM = packageManager
		}
	}
	return globalPM, pmErr
}

func (l *Listener) buildAndroidRules(tunOptions *tun.Options) error {
	packageManager, err := getPackageManager()
	if err != nil {
		return err
	}
	tunOptions.BuildAndroidRules(packageManager, l.handler)
	return nil
}

func findPackageName(metadata *constant.Metadata) (string, error) {
	packageManager, err := getPackageManager()
	if err != nil {
		return "", err
	}
	uid := metadata.Uid
	if sharedPackage, loaded := packageManager.SharedPackageByID(uid % 100000); loaded {
		return sharedPackage, nil
	}
	if packageName, loaded := packageManager.PackageByID(uid % 100000); loaded {
		return packageName, nil
	}
	return "", errors.New("package not found")
}

func init() {
	if !features.CMFA {
		process.DefaultPackageNameResolver = findPackageName
	}
}
