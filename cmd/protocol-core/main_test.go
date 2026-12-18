package main

import (
	"testing"
	"time"
)

func TestLoadConfigDefaults(t *testing.T) {
	t.Setenv(envProtocolName, "sl651")
	t.Setenv(envNamespace, "sensors")
	t.Setenv(envPort, "")
	t.Setenv(envHeaderTimeout, "")
	t.Setenv(envDialTimeout, "")
	t.Setenv(envIdleTimeout, "")
	t.Setenv(envDeadLetterMaxBytes, "")
	t.Setenv(envDeadLetterQueue, "")
	config, err := loadConfig()
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if config.Protocol != "sl651" || config.Namespace != "sensors" || config.Port != 9000 {
		t.Fatalf("config = %+v", config)
	}
	if config.HeaderTimeout != 5*time.Second || config.DialTimeout != 3*time.Second || config.IdleTimeout != 300*time.Second {
		t.Fatalf("timeouts = %+v", config.Config)
	}
	if config.MaxRecordBytes != 8192 || config.DeadLetterQueue != 1024 {
		t.Fatalf("dead letter defaults = %d %d", config.MaxRecordBytes, config.DeadLetterQueue)
	}
}

func TestLoadConfigRequiresProtocolAndNamespace(t *testing.T) {
	t.Setenv(envProtocolName, "")
	t.Setenv(envNamespace, "")
	if _, err := loadConfig(); err == nil {
		t.Fatal("loadConfig without protocol/namespace succeeded")
	}
	t.Setenv(envProtocolName, "sl651")
	if _, err := loadConfig(); err == nil {
		t.Fatal("loadConfig without namespace succeeded")
	}
}

func TestLoadConfigRejectsInvalidValues(t *testing.T) {
	t.Setenv(envProtocolName, "sl651")
	t.Setenv(envNamespace, "sensors")
	t.Setenv(envHeaderTimeout, "soon")
	if _, err := loadConfig(); err == nil {
		t.Fatal("loadConfig accepted an invalid duration")
	}
	t.Setenv(envHeaderTimeout, "")
	t.Setenv(envPort, "notaport")
	if _, err := loadConfig(); err == nil {
		t.Fatal("loadConfig accepted an invalid port")
	}
}

func TestLoadConfigReadsOverrides(t *testing.T) {
	t.Setenv(envProtocolName, "sl651")
	t.Setenv(envNamespace, "sensors")
	t.Setenv(envPort, "9500")
	t.Setenv(envHeaderTimeout, "2s")
	t.Setenv(envDeadLetterQueue, "7")
	config, err := loadConfig()
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if config.Port != 9500 || config.HeaderTimeout != 2*time.Second || config.DeadLetterQueue != 7 {
		t.Fatalf("config = %+v", config)
	}
}
