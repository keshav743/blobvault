package types

const (
	NodeMetaFile      = "node.meta"
	DefaultVolumeName = "volume1"
)

type NodeMeta struct {
	NodeID    string `json:"node_id"`
	CreatedAt string `json:"created_at"`
}
