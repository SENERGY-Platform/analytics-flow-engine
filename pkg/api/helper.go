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
	"log/slog"

	"github.com/SENERGY-Platform/analytics-flow-engine/lib"
	"github.com/SENERGY-Platform/analytics-flow-engine/pkg/service"
)

func handleError(err error) error {
	if err == nil {
		return nil
	}

	var swapped *service.SwappedOperatorRefsError
	switch {
	case errors.As(err, &swapped):
		// The one bad request whose text the caller gets: it names the reference and
		// the order filterIds expects, which is how to fix the request.
		return lib.NewInputError(errors.New(swapped.Error()))
	case errors.As(err, new(*lib.NotFoundError)):
		return lib.NewNotFoundError(errors.New(MessageNotFound))
	case errors.As(err, new(*lib.ForbiddenError)):
		return lib.NewForbiddenError(errors.New(MessageForbidden))
	case errors.As(err, new(*lib.InputError)):
		return lib.NewInputError(errors.New(MessageBadInput))
	default:
		return lib.NewInternalError(errors.New(MessageSomethingWrong))
	}
}

// errorLevel is the log level of a failed request. A missing or foreign pipeline, a
// refused right or a bad request is the caller's matter and logs as a warning, since
// every ERROR line alerts.
func errorLevel(err error) slog.Level {
	switch handleError(err).(type) {
	case *lib.NotFoundError, *lib.ForbiddenError, *lib.InputError:
		return slog.LevelWarn
	}
	return slog.LevelError
}
