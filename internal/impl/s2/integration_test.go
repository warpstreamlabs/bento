package s2

import (
	"context"
	"testing"
	"time"

	dockercontainer "github.com/moby/moby/api/types/container"
	dockernetwork "github.com/moby/moby/api/types/network"
	"github.com/ory/dockertest/v4"
	"github.com/s2-streamstore/s2-sdk-go/s2"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service/integration"

	_ "github.com/warpstreamlabs/bento/public/components/pure"
)

func TestIntegrationS2(t *testing.T) {
	integration.CheckSkip(t)

	pool := dockertest.NewPoolT(t, "", dockertest.WithMaxWait(time.Minute))

	resource := pool.RunT(t, "ghcr.io/s2-streamstore/s2",
		dockertest.WithTag("latest"),
		dockertest.WithCmd([]string{"lite"}),
		dockertest.WithContainerConfig(func(c *dockercontainer.Config) {
			c.ExposedPorts = dockernetwork.PortSet{
				dockernetwork.MustParsePort("80/tcp"): {},
			}
		}),
		dockertest.WithoutReuse(),
	)

	endpoint := "http://localhost:" + resource.GetPort("80/tcp")
	t.Setenv("S2_ACCOUNT_ENDPOINT", endpoint)
	t.Setenv("S2_BASIN_ENDPOINT", endpoint)

	client, err := s2.New("test", &s2.ClientOptions{
		Endpoints: &s2.Endpoints{Account: endpoint, Basin: endpoint},
	})
	require.NoError(t, err)

	const basinName = "bento-integration"
	require.NoError(t, pool.Retry(t.Context(), 0, func() error {
		_, err := client.Basins.Create(t.Context(), s2.CreateBasinArgs{Basin: basinName})
		return err
	}))
	basin := client.Basin(basinName)

	template := `
output:
  s2:
    basin: bento-integration
    stream: stream-$ID
    access_token: test

input:
  s2:
    basin: bento-integration
    streams: [ stream-$ID ]
    access_token: test
    cache: seq_num

cache_resources:
  - label: seq_num
    memory: {}
`
	suite := integration.StreamTests(
		integration.StreamTestOpenClose(),
		integration.StreamTestMetadata(),
		integration.StreamTestSendBatch(10),
		integration.StreamTestStreamSequential(1000),
		integration.StreamTestStreamParallel(1000),
		integration.StreamTestStreamIsolated(1000),
		integration.StreamTestCheckpointCapture(),
		integration.StreamTestStreamParallelLossy(1000),
		integration.StreamTestStreamParallelLossyThroughReconnect(1000),
	)
	suite.Run(
		t, template,
		integration.StreamTestOptPreTest(func(t testing.TB, ctx context.Context, vars *integration.StreamTestConfigVars) {
			_, err := basin.Streams.Create(ctx, s2.CreateStreamArgs{
				Stream: s2.StreamName("stream-" + vars.ID),
			})
			require.NoError(t, err)
		}),
	)
}
