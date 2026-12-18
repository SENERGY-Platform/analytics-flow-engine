/*
 * Copyright 2026 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package api

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"testing"

	"github.com/SENERGY-Platform/analytics-flow-engine/lib"
	"github.com/SENERGY-Platform/analytics-flow-engine/pkg/service"
	"github.com/SENERGY-Platform/analytics-flow-engine/pkg/util"
)

func TestErrorLevel(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want slog.Level
	}{
		{"missing pipeline", lib.NewNotFoundError(errors.New("could not find pipeline x")), slog.LevelWarn},
		{"foreign pipeline", lib.NewForbiddenError(lib.NewNotFoundError(errors.New("could not access pipeline x"))), slog.LevelWarn},
		{"swapped operator input", lib.NewInputError(errors.New(`operator input "p:o" looks like "<pipeline id>:<operator id>"`)), slog.LevelWarn},
		{"registry failure", errors.New("pipeline API - 500"), slog.LevelError},
	}
	for _, c := range cases {
		if got := errorLevel(c.err); got != c.want {
			t.Errorf("%s: errorLevel = %v, want %v", c.name, got, c.want)
		}
	}
}

// A bad request is the caller's fault and answered as such, not as a 500.
func TestHandleErrorAnswersBadInputWith400(t *testing.T) {
	err := handleError(fmt.Errorf("export: %w", lib.NewInputError(errors.New("unknown export"))))
	if got := util.GetStatusCode(err); got != http.StatusBadRequest {
		t.Fatalf("status = %d for %v, want 400", got, err)
	}
}

// Only the swapped-reference hint is passed on; any other bad request keeps the fixed
// text, since its message may name internals.
func TestOtherBadRequestsKeepTheFixedText(t *testing.T) {
	err := handleError(fmt.Errorf("operator op-1: %w", lib.NewInputError(errors.New("import imp-1 has 2 exports"))))
	if err.Error() != MessageBadInput {
		t.Errorf("text = %q, want %q", err.Error(), MessageBadInput)
	}
}

func TestTheSwappedReferenceHintIsPassedOn(t *testing.T) {
	swapped := &service.SwappedOperatorRefsError{Refs: []string{"pipe-9:src-op"}}
	err := handleError(fmt.Errorf("setup: %w", lib.NewInputError(swapped)))
	if err.Error() != swapped.Error() || util.GetStatusCode(err) != http.StatusBadRequest {
		t.Errorf("%d %q, want 400 %q", util.GetStatusCode(err), err.Error(), swapped.Error())
	}
}
