package policy

import (
	"context"
	"errors"
	"testing"
)

func TestLoadLibrary_RefusesInProduction(t *testing.T) {
	t.Setenv("SUPERCLUSTER_ENV", "production")
	svc, err := NewService(WithServiceKeyRegistry(NewInMemoryKeyRegistry()))
	if err != nil {
		t.Fatalf("service: %v", err)
	}
	if err := svc.LoadLibrary(context.Background(), "acme"); !errors.Is(err, ErrLibraryInProduction) {
		t.Fatalf("LoadLibrary: want ErrLibraryInProduction, got %v", err)
	}
	if _, err := svc.LoadLibraryPolicy(context.Background(), "acme", "tenant_isolation"); !errors.Is(err, ErrLibraryInProduction) {
		t.Fatalf("LoadLibraryPolicy: want ErrLibraryInProduction, got %v", err)
	}
	if got := svc.ListActiveBundles("acme"); len(got) != 0 {
		t.Fatalf("a refused library load still activated %d bundle(s)", len(got))
	}
}

func TestLoadLibrary_WorksOutsideProduction(t *testing.T) {
	t.Setenv("SUPERCLUSTER_ENV", "")
	svc, err := NewService(WithServiceKeyRegistry(NewInMemoryKeyRegistry()))
	if err != nil {
		t.Fatalf("service: %v", err)
	}
	if err := svc.LoadLibrary(context.Background(), "acme"); err != nil {
		t.Fatalf("LoadLibrary outside production: %v", err)
	}
	if len(svc.ListActiveBundles("acme")) == 0 {
		t.Fatal("LoadLibrary outside production activated nothing")
	}
}

func TestLibraryAccessor_StillReadableInProduction(t *testing.T) {
	t.Setenv("SUPERCLUSTER_ENV", "production")
	refs, err := Library()
	if err != nil {
		t.Fatalf("Library() must stay readable in production: %v", err)
	}
	if len(refs) == 0 {
		t.Fatal("Library() returned no examples")
	}
}

func TestLoadLibrary_RefusesInProductionRegardlessOfSpelling(t *testing.T) {
	for _, spelling := range []string{"production", "Production", "PRODUCTION", "prod", " production ", "production\n"} {
		t.Run(spelling, func(t *testing.T) {
			t.Setenv("SUPERCLUSTER_ENV", spelling)
			svc, err := NewService(WithServiceKeyRegistry(NewInMemoryKeyRegistry()))
			if err != nil {
				t.Fatalf("service: %v", err)
			}
			if err := svc.LoadLibrary(context.Background(), "acme"); !errors.Is(err, ErrLibraryInProduction) {
				t.Fatalf("SUPERCLUSTER_ENV=%q must refuse the example library, got %v", spelling, err)
			}
		})
	}
}

func TestLoadLibrary_NonProductionNamesStillLoad(t *testing.T) {
	for _, spelling := range []string{"staging", "preproduction", "production-like", "dev", ""} {
		t.Run(spelling, func(t *testing.T) {
			t.Setenv("SUPERCLUSTER_ENV", spelling)
			svc, err := NewService(WithServiceKeyRegistry(NewInMemoryKeyRegistry()))
			if err != nil {
				t.Fatalf("service: %v", err)
			}
			if err := svc.LoadLibrary(context.Background(), "acme"); err != nil {
				t.Fatalf("SUPERCLUSTER_ENV=%q must still load the examples: %v", spelling, err)
			}
		})
	}
}
