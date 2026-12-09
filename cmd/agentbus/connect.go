package main

import (
	"net/http"

	"github.com/awojtas/agentbus/local"
)

// connect dials this host's daemon. Tests replace it with a fake daemon.
var connect = func() (*http.Client, string, error) {
	dir, err := local.Dir()
	if err != nil {
		return nil, "", err
	}
	return local.Client(dir)
}
