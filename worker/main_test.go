package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/carolsimone/continuo/worker/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNameMatchesDirectory(t *testing.T) {
	wd, err := os.Getwd()
	require.NoError(t, err)
	assert.Equal(t, filepath.Base(wd), config.Name)
}
