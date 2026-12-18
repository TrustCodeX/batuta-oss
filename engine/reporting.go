package main

import (
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/getsentry/sentry-go"
)

// Only the HTTP instrumentation can report failures. No request, panic text,
// task input, global hub, request-scoped breadcrumbs or user data is attached.
type errorReporter func(route string, status int)

func reporter() (errorReporter, func()) {
	dsn, env := os.Getenv("SENTRY_DSN"), os.Getenv("SENTRY_ENVIRONMENT")
	noop := func() {}
	if dsn == "" || env == "" {
		return nil, noop
	}
	client, err := sentry.NewClient(sentry.ClientOptions{
		Dsn: dsn, Environment: env, Release: buildVersion,
		DisableClientReports: true,
		BeforeSend: func(e *sentry.Event, _ *sentry.EventHint) *sentry.Event {
			return &sentry.Event{EventID: e.EventID, Timestamp: e.Timestamp, Platform: "go",
				Level: sentry.LevelError, Environment: env, Release: buildVersion, Exception: e.Exception}
		},
	})
	if err != nil {
		log.Print("Invalid error reporting configuration")
		return nil, noop
	}
	send := func(route string, status int) {
		kind := "HTTPError"
		if status == 0 {
			kind = "HandlerPanic"
		} else {
			route += " HTTP " + strconv.Itoa(status)
		}
		stack := &sentry.Stacktrace{}
		for _, f := range sentry.NewStacktrace().Frames {
			file := filepath.Base(f.AbsPath)
			if file == "." {
				file = filepath.Base(f.Filename)
			}
			if filepath.Ext(file) != ".go" {
				continue
			}
			stack.Frames = append(stack.Frames, sentry.Frame{Filename: file, Function: f.Function, Lineno: f.Lineno, InApp: f.InApp})
		}
		event := sentry.NewEvent()
		event.Exception = []sentry.Exception{{Type: kind, Value: route, Stacktrace: stack}}
		client.CaptureEvent(event, nil, nil)
	}
	return send, func() { client.Flush(2 * time.Second); client.Close() }
}

func (send errorReporter) catchPanic(req *http.Request) {
	if v := recover(); v != nil {
		if v != http.ErrAbortHandler {
			send(req.Pattern, 0)
		}
		panic(v) // net/http retains ownership of the original failure.
	}
}
