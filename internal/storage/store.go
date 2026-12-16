package storage

type Store interface {
	Put(key string, value string) error
	Get(key string) (string, error)
	Delete(key string) error
}

var _ Store = (*InMemoryStore)(nil)
