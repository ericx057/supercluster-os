package policy

import (
	"fmt"
	"time"
)

// AssertActiveBundles fails when tenant has no active bundles: such a service
// can only deny, so the caller must refuse to boot.
func AssertActiveBundles(svc *Service, tenant string) error {
	if svc == nil {
		return fmt.Errorf("policy: no policy Service for tenant %q (fail-closed: a caller that can only deny must not boot)", tenant)
	}
	if len(svc.ListActiveBundles(tenant)) == 0 {
		return fmt.Errorf("policy: no active bundles for tenant %q (fail-closed: a caller that can only deny must not boot)", tenant)
	}
	return nil
}

// WaitForActiveBundles polls AssertActiveBundles every interval until timeout,
// because some activation paths are asynchronous.
func WaitForActiveBundles(svc *Service, tenant string, timeout, interval time.Duration) error {
	if interval <= 0 {
		interval = 10 * time.Millisecond
	}
	deadline := time.Now().Add(timeout)
	for {
		err := AssertActiveBundles(svc, tenant)
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return err
		}
		time.Sleep(interval)
	}
}
