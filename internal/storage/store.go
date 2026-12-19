package storage

import "errors"

var ErrKeyNotFound = errors.New("key not found")

type Store interface {
	Put(key string, value string) error
	Get(key string) (string, error)
	Delete(key string) error
	Scan(startKey string, endKey string) ([]Entry, error)
}
