package utils

type ClusterInfo struct {
	// Source identifies the configured archive subdirectory. The base directory has no label.
	Source          string `json:"source,omitempty"`
	Name            string `json:"name"`
	Namespace       string `json:"namespace"`
	SessionName     string `json:"sessionName"`
	CreateTime      string `json:"createTime"`
	CreateTimeStamp int64  `json:"createTimeStamp"`
	OwnerKind       string `json:"ownerKind,omitempty"`
	OwnerName       string `json:"ownerName,omitempty"`
}

// SessionKey identifies a snapshot and its in-flight loads across all configured archives.
func (c ClusterInfo) SessionKey() string {
	key := BuildClusterSessionKey(c.Name, c.Namespace, c.SessionName)
	if c.Source == "" {
		return key
	}
	return c.Source + "/" + key
}

type ClusterInfoList []ClusterInfo

func (a ClusterInfoList) Len() int           { return len(a) }
func (a ClusterInfoList) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ClusterInfoList) Less(i, j int) bool { return a[i].CreateTimeStamp > a[j].CreateTimeStamp } // Sort descending
