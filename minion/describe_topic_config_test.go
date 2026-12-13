package minion

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestNewTopicConfigsRequest(t *testing.T) {
	topics := []kmsg.MetadataResponseTopic{
		{Topic: kmsg.StringPtr("orders")},
		{Topic: kmsg.StringPtr("orders-internal")},
		{Topic: kmsg.StringPtr("payments")},
		{Topic: kmsg.StringPtr("billing.events")},
		{Topic: kmsg.StringPtr("billing-events")},
	}
	var defaults TopicConfig
	defaults.SetDefaults()

	tests := []struct {
		name    string
		allowed []string
		ignored []string
		want    []string
	}{
		{
			name:    "only allowed topics",
			allowed: []string{"orders", "payments"},
			want:    []string{"orders", "payments"},
		},
		{
			name:    "ignored topics take precedence",
			allowed: []string{"/^orders/"},
			ignored: []string{"orders-internal"},
			want:    []string{"orders"},
		},
		{
			name:    "dotted allowed topic matches literally",
			allowed: []string{"billing.events"},
			want:    []string{"billing.events"},
		},
		{
			name:    "dotted ignored topic matches literally",
			allowed: []string{"/^billing/"},
			ignored: []string{"billing.events"},
			want:    []string{"billing-events"},
		},
		{
			name:    "default allows all topics",
			allowed: defaults.AllowedTopics,
			ignored: defaults.IgnoredTopics,
			want:    []string{"orders", "orders-internal", "payments", "billing.events", "billing-events"},
		},
		{
			name:    "bare wildcard allows all topics",
			allowed: []string{".*"},
			want:    []string{"orders", "orders-internal", "payments", "billing.events", "billing-events"},
		},
		{
			name:    "no matching topics",
			allowed: []string{"missing"},
		},
		{
			name: "empty allow list",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &Service{}
			var err error
			s.AllowedTopicsExpr, err = compileRegexes(tt.allowed, compileTopicRegex)
			require.NoError(t, err)
			s.IgnoredTopicsExpr, err = compileRegexes(tt.ignored, compileTopicRegex)
			require.NoError(t, err)

			req := s.newTopicConfigsRequest(topics)

			var names []string
			for _, resource := range req.Resources {
				assert.Equal(t, kmsg.ConfigResourceTypeTopic, resource.ResourceType)
				names = append(names, resource.ResourceName)
			}
			assert.Equal(t, tt.want, names)
		})
	}
}

func TestGetTopicConfigs_NoAllowedTopicsSkipsRequest(t *testing.T) {
	for _, topics := range [][]kmsg.MetadataResponseTopic{
		nil,
		{{Topic: kmsg.StringPtr("denied")}},
	} {
		// A nil client ensures that the empty request path never contacts Kafka.
		s := &Service{
			cache: map[string]interface{}{
				"metadata-default": &kmsg.MetadataResponse{Topics: topics},
			},
		}
		var err error
		s.AllowedTopicsExpr, err = compileRegexes([]string{"allowed"}, compileTopicRegex)
		require.NoError(t, err)

		res, err := s.GetTopicConfigs(context.Background())

		require.NoError(t, err)
		require.NotNil(t, res)
		assert.Empty(t, res.Resources)
	}
}

func TestGetTopicConfigs_OnlyRequestsSelectedTopics(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders", "orders-internal", "payments"))
	require.NoError(t, err)
	t.Cleanup(cluster.Close)

	var requestsMu sync.Mutex
	var requests []*kmsg.DescribeConfigsRequest
	cluster.ControlKey(int16(kmsg.DescribeConfigs), func(req kmsg.Request) (kmsg.Response, error, bool) {
		requestsMu.Lock()
		requests = append(requests, req.(*kmsg.DescribeConfigsRequest))
		requestsMu.Unlock()
		return nil, nil, false
	})

	client, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	allowed, err := compileRegexes([]string{"/^orders/"}, compileTopicRegex)
	require.NoError(t, err)
	ignored, err := compileRegexes([]string{"orders-internal"}, compileTopicRegex)
	require.NoError(t, err)
	s := &Service{
		client:            client,
		AllowedTopicsExpr: allowed,
		IgnoredTopicsExpr: ignored,
		cache: map[string]interface{}{
			"metadata-default": &kmsg.MetadataResponse{Topics: []kmsg.MetadataResponseTopic{
				{Topic: kmsg.StringPtr("orders")},
				{Topic: kmsg.StringPtr("orders-internal")},
				{Topic: kmsg.StringPtr("payments")},
			}},
		},
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err = s.GetTopicConfigs(ctx)
	require.NoError(t, err)

	requestsMu.Lock()
	defer requestsMu.Unlock()
	require.Len(t, requests, 1, "number of DescribeConfigs requests received")
	resources := requests[0].Resources
	require.Len(t, resources, 1)
	assert.Equal(t, kmsg.ConfigResourceTypeTopic, resources[0].ResourceType)
	assert.Equal(t, "orders", resources[0].ResourceName)
}
