// Package faultinject injects errors, panics, delays and cancellations into a
// core.Adapter at named seam points:
//
//	h := faultinject.NewHarness()
//	h.Register(faultinject.SeamConnect, faultinject.Injector{
//		Action:  faultinject.ActionError,
//		Code:    core.SOURCE_UNAVAILABLE,
//		Message: "synthetic_connect_fail",
//		Times:   1,
//	})
//	wrapped := faultinject.Wrap(myAdapter, h)
package faultinject
