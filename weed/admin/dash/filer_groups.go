package dash

import (
	"cmp"
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
)

// FilerGroupPathPrefix starts the path of every page about one named filer
// group: /filer-group/<name>/<page>. The default group has the plain paths.
const FilerGroupPathPrefix = "/filer-group/"

// FilerGroupPath returns the path in front of the pages of a filer group.
func FilerGroupPath(filerGroup string) string {
	if filerGroup == "" {
		return ""
	}
	return FilerGroupPathPrefix + url.PathEscape(filerGroup)
}

// FilerGroupInfo is one row of the filer groups page.
type FilerGroupInfo struct {
	Name      string   `json:"name"`
	Filers    []string `json:"filers"`
	S3Servers int      `json:"s3_servers"`
	// Path is in front of the pages of this group.
	Path string `json:"path"`
}

type FilerGroupsData struct {
	Groups      []FilerGroupInfo `json:"groups"`
	LastUpdated time.Time        `json:"last_updated"`
}

// ServesAllFilerGroups tells whether this server manages every filer group. One
// started with -filerGroup manages that group alone, and so does a view.
func (s *AdminServer) ServesAllFilerGroups() bool {
	return s.filerGroup == "" && s.clusterServer == nil
}

// FilerGroup returns the filer group whose files and buckets this server shows.
func (s *AdminServer) FilerGroup() string {
	return s.filerGroup
}

// ForFilerGroup returns a view of another filer group: its files, buckets, users
// and topics, with the volumes, workers and jobs of the whole cluster.
// It has no s3PublicEndpoint: that one leads to the default group's gateways.
func (s *AdminServer) ForFilerGroup(filerGroup string) *AdminServer {
	view := &AdminServer{
		clusterServer:                 s,
		masterClient:                  s.masterClient,
		templateFS:                    s.templateFS,
		dataDir:                       s.dataDir,
		filerGroup:                    filerGroup,
		grpcDialOption:                s.grpcDialOption,
		filerTokenSource:              s.filerTokenSource,
		cacheExpiration:               s.cacheExpiration,
		filerCacheExpiration:          s.filerCacheExpiration,
		configPersistence:             s.configPersistence,
		maintenanceManager:            s.maintenanceManager,
		plugin:                        s.plugin,
		pluginLock:                    s.pluginLock,
		adminPresenceLock:             s.adminPresenceLock,
		schedulerElection:             s.schedulerElection,
		expireJobHandler:              s.expireJobHandler,
		workerGrpcServer:              s.workerGrpcServer,
		collectionStatsCacheThreshold: s.collectionStatsCacheThreshold,
		s3TablesManager:               newS3TablesManager(),
		icebergPort:                   s.icebergPort,
		lancePort:                     s.lancePort,
		uploadMaxSize:                 s.uploadMaxSize,
	}
	view.s3VectorsServer = newS3VectorsServer(view)
	view.topicRetentionPurger = NewTopicRetentionPurger(view)
	view.initCredentialManager()
	return view
}

// signIns returns the logins that all views share: a view can be built again at
// any time, and the admin password has one limit, not one per filer group.
func (s *AdminServer) signIns() *signInState {
	if s.clusterServer != nil {
		return s.clusterServer.signIns()
	}
	return &s.signInState
}

// clusterNodesRequest asks for the nodes of every filer group this server
// manages, where listClusterNodesRequest asks for those of its own group.
func (s *AdminServer) clusterNodesRequest(clientType string) *master_pb.ListClusterNodesRequest {
	request := s.listClusterNodesRequest(clientType)
	request.AllFilerGroups = s.ServesAllFilerGroups()
	return request
}

// otherFilerGroupPath returns the path in front of the pages of the group of a
// node. It is empty where all nodes are of the server's own group.
func (s *AdminServer) otherFilerGroupPath(filerGroup string) string {
	if s.ServesAllFilerGroups() {
		return FilerGroupPath(filerGroup)
	}
	return ""
}

// filerGroupNodes returns the filer groups this server manages that have a
// filer running, sorted by name. It keeps the last answer if the master does
// not give a new one.
func (s *AdminServer) filerGroupNodes() []*plugin_pb.FilerGroupNodes {
	s.filerGroupsMu.Lock()
	defer s.filerGroupsMu.Unlock()
	if len(s.filerGroups) > 0 && time.Since(s.lastFilerGroupsUpdate) < s.filerCacheExpiration {
		return s.filerGroups
	}
	if time.Now().Before(s.filerGroupsRetryAt) {
		return s.filerGroups
	}

	ctx, cancel := context.WithTimeout(context.Background(), masterWait)
	defer cancel()
	var filers, s3Servers []*master_pb.ListClusterNodesResponse_ClusterNode
	err := s.masterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		resp, err := client.ListClusterNodes(ctx, s.clusterNodesRequest(cluster.FilerType))
		if err != nil {
			return err
		}
		filers = resp.ClusterNodes
		if resp, err = client.ListClusterNodes(ctx, s.clusterNodesRequest(cluster.S3Type)); err != nil {
			return err
		}
		s3Servers = resp.ClusterNodes
		return nil
	})
	if err != nil {
		glog.Warningf("Failed to list filer groups: %v", err)
		s.filerGroupsRetryAt = time.Now().Add(masterRetryDelay)
		return s.filerGroups
	}
	s.filerGroups = groupClusterNodes(filers, s3Servers)
	s.lastFilerGroupsUpdate = time.Now()
	return s.filerGroups
}

func groupClusterNodes(filers, s3Servers []*master_pb.ListClusterNodesResponse_ClusterNode) (groups []*plugin_pb.FilerGroupNodes) {
	byName := make(map[string]*plugin_pb.FilerGroupNodes)
	for _, node := range filers {
		address := strings.TrimSpace(node.Address)
		if address == "" {
			continue
		}
		group := byName[node.FilerGroup]
		if group == nil {
			group = &plugin_pb.FilerGroupNodes{FilerGroup: node.FilerGroup}
			byName[node.FilerGroup] = group
			groups = append(groups, group)
		}
		if !slices.Contains(group.FilerAddresses, address) {
			group.FilerAddresses = append(group.FilerAddresses, address)
		}
	}
	for _, node := range s3Servers {
		address := strings.TrimSpace(node.Address)
		group := byName[node.FilerGroup]
		if group == nil || address == "" || slices.Contains(group.S3GrpcAddresses, address) {
			continue
		}
		group.S3GrpcAddresses = append(group.S3GrpcAddresses, address)
		if url := lanceNamespaceURL(address, node.LancePort, node.LanceTls); url != "" {
			group.LanceNamespaceUrls = append(group.LanceNamespaceUrls, url)
		}
	}
	slices.SortFunc(groups, func(a, b *plugin_pb.FilerGroupNodes) int { return cmp.Compare(a.FilerGroup, b.FilerGroup) })
	return groups
}

// HasFilerGroup tells whether a filer of the group is running.
func (s *AdminServer) HasFilerGroup(filerGroup string) bool {
	return slices.ContainsFunc(s.filerGroupNodes(), func(group *plugin_pb.FilerGroupNodes) bool {
		return group.FilerGroup == filerGroup
	})
}

// OnlyNamedFilerGroups tells whether every running filer is in a named group, so
// that the pages of the default group have nothing to show.
func (s *AdminServer) OnlyNamedFilerGroups() bool {
	return s.ServesAllFilerGroups() && len(s.filerGroupNodes()) > 0 && !s.HasFilerGroup("")
}

// GetFilerGroups lists the filer groups this server manages.
func (s *AdminServer) GetFilerGroups() FilerGroupsData {
	data := FilerGroupsData{Groups: []FilerGroupInfo{}, LastUpdated: time.Now()}
	for _, nodes := range s.filerGroupNodes() {
		group := FilerGroupInfo{Name: nodes.FilerGroup, S3Servers: len(nodes.S3GrpcAddresses)}
		if s.ServesAllFilerGroups() {
			group.Path = FilerGroupPath(nodes.FilerGroup)
		} else {
			group.Name = s.filerGroup
		}
		for _, address := range nodes.FilerAddresses {
			group.Filers = append(group.Filers, pb.ServerAddress(address).ToHttpAddress())
		}
		slices.Sort(group.Filers)
		data.Groups = append(data.Groups, group)
	}
	return data
}

// purgeTopicsOfFilerGroups applies the retention of the topics in every filer
// group this server manages.
func (s *AdminServer) purgeTopicsOfFilerGroups() error {
	brokers := make(map[string]bool)
	err := s.WithMasterClient(func(client master_pb.SeaweedClient) error {
		resp, err := client.ListClusterNodes(context.Background(), s.clusterNodesRequest(cluster.BrokerType))
		if err != nil {
			return err
		}
		for _, node := range resp.ClusterNodes {
			brokers[node.FilerGroup] = true
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("list brokers: %w", err)
	}
	if len(brokers) == 0 {
		return fmt.Errorf("no brokers found in cluster")
	}
	var failed []string
	for filerGroup := range brokers {
		purger := s.topicRetentionPurger
		if filerGroup != s.filerGroup {
			purger = NewTopicRetentionPurger(s.ForFilerGroup(filerGroup))
		}
		if err := purger.PurgeExpiredTopicData(); err != nil {
			failed = append(failed, fmt.Sprintf("filer group %q: %v", filerGroup, err))
		}
	}
	if len(failed) > 0 {
		slices.Sort(failed)
		return fmt.Errorf("%s", strings.Join(failed, "; "))
	}
	return nil
}
