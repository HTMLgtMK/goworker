package memory

import (
	"errors"
	"reflect"
	"testing"
)

func TestOwnerIDAndActorValidation(t *testing.T) {
	if err := OwnerID("profile-a").Validate(); err != nil {
		t.Fatalf("valid owner: %v", err)
	}
	if err := OwnerID("").Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty owner error = %v, want ErrInvalid", err)
	}
	if err := (Actor{Kind: ActorOperator, ID: "cli"}).Validate(); err != nil {
		t.Fatalf("valid operator actor: %v", err)
	}
	if err := (Actor{Kind: ActorModel, ID: "extractor"}).Validate(); err != nil {
		t.Fatalf("valid model actor: %v", err)
	}
	if err := (Actor{Kind: ActorOperator}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("actor without identity error = %v, want ErrInvalid", err)
	}
	if err := (Actor{Kind: ActorKind("unknown"), ID: "host"}).Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown actor kind error = %v, want ErrInvalid", err)
	}
}

func TestScopeValidationReservesUnsupportedKinds(t *testing.T) {
	for _, scope := range []Scope{
		{Kind: ScopeGlobal},
		{Kind: ScopeSession, ID: "canonical-session"},
	} {
		if err := scope.Validate(); err != nil {
			t.Errorf("valid scope %+v: %v", scope, err)
		}
	}
	for _, scope := range []Scope{
		{Kind: ScopeGlobal, ID: "not-global"},
		{Kind: ScopeSession},
		{Kind: ScopeProject, ID: "project-a"},
		{Kind: ScopeWorkspace, ID: "workspace-a"},
		{Kind: ScopeKind("unknown"), ID: "id"},
	} {
		err := scope.Validate()
		if err == nil {
			t.Errorf("invalid scope %+v accepted", scope)
		}
		if (scope.Kind == ScopeProject || scope.Kind == ScopeWorkspace || scope.Kind == ScopeKind("unknown")) && !errors.Is(err, ErrUnsupportedScope) {
			t.Errorf("scope %+v error = %v, want ErrUnsupportedScope", scope, err)
		}
	}
}

func TestCategoryValidation(t *testing.T) {
	for _, category := range []Category{CategoryProfile, CategoryPreference, CategoryKnowledge, CategoryExperience, CategoryTask, CategoryLegacy} {
		if err := category.Validate(); err != nil {
			t.Errorf("category %q: %v", category, err)
		}
	}
	if err := Category("free-form").Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown category error = %v, want ErrInvalid", err)
	}
}

func TestCapabilitiesAreNarrowAndHaveNoRawChangeApplication(t *testing.T) {
	reader := reflect.TypeOf((*ReaderCapability)(nil)).Elem()
	manager := reflect.TypeOf((*ManagementCapability)(nil)).Elem()
	notifier := reflect.TypeOf((*EvidenceNotifier)(nil)).Elem()
	readerMethods := interfaceMethods(reader)
	if len(readerMethods) != 1 || readerMethods[0] != "Search" {
		t.Fatalf("reader methods = %v, want only Search", readerMethods)
	}
	notifierMethods := interfaceMethods(notifier)
	if len(notifierMethods) != 1 || notifierMethods[0] != "NotifyCommitted" {
		t.Fatalf("notifier methods = %v, want only NotifyCommitted", notifierMethods)
	}
	for _, method := range []string{"Remember", "Update", "Archive", "Forget"} {
		if _, ok := manager.MethodByName(method); !ok {
			t.Errorf("management capability missing %s", method)
		}
	}
	if _, ok := manager.MethodByName("ApplyChanges"); ok {
		t.Fatal("management capability exposes raw change application")
	}
}

func interfaceMethods(iface reflect.Type) []string {
	methods := make([]string, iface.NumMethod())
	for i := range methods {
		methods[i] = iface.Method(i).Name
	}
	return methods
}
