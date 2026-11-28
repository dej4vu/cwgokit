package gormx

import (
	"errors"
	"fmt"
	"testing"

	"gorm.io/gorm"

	"github.com/dej4vu/cwgokit/bizerr"
)

type notFoundUser struct {
	ID   int64
	Name string
}

func TestIsNotFound(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "gorm record not found", err: gorm.ErrRecordNotFound, want: true},
		{name: "wrapped record not found", err: fmt.Errorf("query user: %w", gorm.ErrRecordNotFound), want: true},
		{name: "other error", err: errors.New("connection refused"), want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsNotFound(tt.err); got != tt.want {
				t.Fatalf("IsNotFound(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestWrapNotFound(t *testing.T) {
	value, err := WrapNotFound(notFoundUser{ID: 7, Name: "alice"}, gorm.ErrRecordNotFound)
	if !errors.Is(err, bizerr.RecordNotFound) {
		t.Fatalf("WrapNotFound error = %v, want bizerr.RecordNotFound", err)
	}
	if value.ID != 0 || value.Name != "" {
		t.Fatalf("WrapNotFound value = %+v, want zero value", value)
	}

	input := notFoundUser{ID: 7, Name: "alice"}
	value, err = WrapNotFound(input, nil)
	if err != nil {
		t.Fatalf("WrapNotFound(nil) error = %v", err)
	}
	if value != input {
		t.Fatalf("WrapNotFound(nil) value = %+v, want %+v", value, input)
	}
}

func TestWrapNotFoundPointer(t *testing.T) {
	input := &notFoundUser{ID: 7, Name: "alice"}
	value, err := WrapNotFound(input, fmt.Errorf("query user: %w", gorm.ErrRecordNotFound))
	if !errors.Is(err, bizerr.RecordNotFound) {
		t.Fatalf("WrapNotFound error = %v, want bizerr.RecordNotFound", err)
	}
	if value != nil {
		t.Fatalf("WrapNotFound value = %+v, want nil", value)
	}
}

func TestIgnoreNotFound(t *testing.T) {
	value, err := IgnoreNotFound(notFoundUser{ID: 7, Name: "alice"}, gorm.ErrRecordNotFound)
	if err != nil {
		t.Fatalf("IgnoreNotFound error = %v, want nil", err)
	}
	if value.ID != 0 || value.Name != "" {
		t.Fatalf("IgnoreNotFound value = %+v, want zero value", value)
	}

	input := notFoundUser{ID: 7, Name: "alice"}
	value, err = IgnoreNotFound(input, nil)
	if err != nil {
		t.Fatalf("IgnoreNotFound(nil) error = %v", err)
	}
	if value != input {
		t.Fatalf("IgnoreNotFound(nil) value = %+v, want %+v", value, input)
	}
}
