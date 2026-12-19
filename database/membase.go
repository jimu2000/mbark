package database

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

var (
	cacheKey          = "MemoryBaseKey"
	cacheDeviceRecord = &DeviceRecord{Type: DeviceTypeIOS}
)

type MemBase struct{ mu sync.RWMutex }

func NewMemBase() Database {
	return &MemBase{}
}

func (d *MemBase) CountAll() (int, error) {
	return 1, nil
}

func (d *MemBase) DeviceTokenByKey(key string) (*DeviceRecord, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if cacheKey == key && cacheDeviceRecord.Token != "" {
		return &DeviceRecord{Token: cacheDeviceRecord.Token, Type: cacheDeviceRecord.Type, UpdatedAt: cacheDeviceRecord.UpdatedAt}, nil
	}
	return nil, fmt.Errorf("key not found")
}

func (d *MemBase) SaveDeviceTokenByKey(key, token, deviceType string) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if key != "" && key != cacheKey {
		return "", fmt.Errorf("key not found")
	}
	// Deep copy prevents Fiber memory overwrite bugs.
	cacheDeviceRecord = &DeviceRecord{
		Token:     strings.Clone(token),
		Type:      normalizeDeviceType(deviceType),
		UpdatedAt: time.Now().Unix(),
	}
	return key, nil
}

func (d *MemBase) RegisterDeviceToken(key, token, deviceType string, allowOverwrite bool) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if key != "" && key != cacheKey {
		return "", fmt.Errorf("key not found")
	}
	if cacheDeviceRecord.Token != "" && cacheDeviceRecord.Token != token && !allowOverwrite {
		return "", ErrKeyConflict
	}
	cacheDeviceRecord = &DeviceRecord{Token: token, Type: normalizeDeviceType(deviceType), UpdatedAt: time.Now().Unix()}
	return cacheKey, nil
}

func (d *MemBase) DeleteDeviceByKey(key string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if key != "" && key != cacheKey {
		return fmt.Errorf("key not found")
	}
	cacheDeviceRecord = &DeviceRecord{Type: DeviceTypeIOS}
	return nil
}

func (d *MemBase) Close() error {
	return nil
}
