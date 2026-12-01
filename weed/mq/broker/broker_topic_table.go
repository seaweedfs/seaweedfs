package broker

import (
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
)

// requestedTopicTable is the table a configure leaves the topic with: an unset
// request keeps stored, an empty table bucket ARN detaches it.
func requestedTopicTable(requested, stored *mq_pb.TopicTable) *mq_pb.TopicTable {
	if requested == nil {
		return stored
	}
	if requested.TableBucketArn == "" {
		return nil
	}
	return requested
}
