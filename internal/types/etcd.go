package types

// Node represents the format in which a granite registers itself to etcd topo server
type Node struct {
	ID        string
	Addr      string
	Zone      string
	Region    string
	ClusterID string
}
