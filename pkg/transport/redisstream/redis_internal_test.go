package redisstream

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vuon-web/go-event/pkg/config"
)

func TestEncodeDecodeFieldsRoundTrip(t *testing.T) {
	headers := map[string]string{"x-event-id": "evt-1", "x-event-type": "survey.created"}
	fields := encodeFields([]byte(`{"foo":"bar"}`), headers, 3)

	payload, gotHeaders, deliveryCount := decodeFields(fields)

	assert.Equal(t, []byte(`{"foo":"bar"}`), payload)
	assert.Equal(t, headers, gotHeaders)
	assert.Equal(t, 3, deliveryCount)
}

func TestEncodeFieldsReservedNames(t *testing.T) {
	fields := encodeFields([]byte("data"), nil, 1)

	assert.Contains(t, fields, fieldPayload)
	assert.Contains(t, fields, fieldDeliveryCount)
	assert.Equal(t, "1", fields[fieldDeliveryCount])
}

func TestDecodeFieldsDefaultsDeliveryCountToOne(t *testing.T) {
	_, _, deliveryCount := decodeFields(map[string]interface{}{
		fieldPayload: "data",
	})
	assert.Equal(t, 1, deliveryCount)
}

func TestDecodeFieldsIgnoresMalformedDeliveryCount(t *testing.T) {
	_, _, deliveryCount := decodeFields(map[string]interface{}{
		fieldPayload:       "data",
		fieldDeliveryCount: "not-a-number",
	})
	assert.Equal(t, 1, deliveryCount, "malformed delivery_count should fall back to 1, not panic or zero out")
}

func TestDecodeFieldsHeaderPrefixStripped(t *testing.T) {
	_, headers, _ := decodeFields(map[string]interface{}{
		fieldPayload:                "data",
		headerFieldPrefix + "trace": "abc123",
	})
	assert.Equal(t, "abc123", headers["trace"])
	_, hasPrefixed := headers[headerFieldPrefix+"trace"]
	assert.False(t, hasPrefixed, "the h: prefix must not leak into the decoded header key")
}

func TestDecodeFieldsNoHeadersReturnsNilMap(t *testing.T) {
	_, headers, _ := decodeFields(map[string]interface{}{
		fieldPayload: "data",
	})
	assert.Nil(t, headers)
}

func TestOptionsFromExtraDefaults(t *testing.T) {
	opts := optionsFromExtra(nil).withDefaults()

	assert.Equal(t, int64(10), opts.BatchSize)
	assert.Positive(t, opts.BlockInterval)
	assert.Positive(t, opts.ReclaimInterval)
	assert.Positive(t, opts.ReclaimMinIdle)
	assert.Positive(t, opts.MaxLen)
	assert.Positive(t, opts.CommandTimeout)
}

func TestOptionsFromExtraOverrides(t *testing.T) {
	opts := optionsFromExtra(map[string]any{
		"batch_size": int64(50),
		"max_len":    int64(500),
	})

	assert.Equal(t, int64(50), opts.BatchSize)
	assert.Equal(t, int64(500), opts.MaxLen)
}

func TestSplitAddrs(t *testing.T) {
	cases := map[string][]string{
		"a:1":               {"a:1"},
		"a:1,b:2,c:3":       {"a:1", "b:2", "c:3"},
		" a:1 , b:2 , c:3 ": {"a:1", "b:2", "c:3"},
		"a:1,,b:2":          {"a:1", "b:2"},
		"":                  {},
	}
	for input, want := range cases {
		assert.Equal(t, want, splitAddrs(input), "splitAddrs(%q)", input)
	}
}

func TestNewClientStandaloneMode(t *testing.T) {
	// No sentinel_master in Extra: takes the standalone path, which parses
	// cfg.URL as a redis:// URL. NewClient doesn't dial, so a well-formed
	// URL succeeds without a live server.
	rdb, err := newClient(config.Config{URL: "redis://127.0.0.1:6379/0"})
	require.NoError(t, err)
	require.NotNil(t, rdb)
	assert.Equal(t, "127.0.0.1:6379", rdb.Options().Addr)
}

func TestNewClientStandaloneModeInvalidURL(t *testing.T) {
	_, err := newClient(config.Config{URL: "not a valid redis url"})
	assert.Error(t, err)
}

func TestNewClientSentinelMode(t *testing.T) {
	// With sentinel_master set, cfg.URL is treated as a comma-separated
	// list of Sentinel addresses, not a redis:// URL — so a string that
	// would fail redis.ParseURL must succeed here, proving the Sentinel
	// branch was taken instead of the standalone one.
	rdb, err := newClient(config.Config{
		URL:      "sentinel-1:26379,sentinel-2:26379,sentinel-3:26379",
		Password: "redis123",
		Extra: map[string]any{
			"sentinel_master":   "mymaster",
			"sentinel_password": "redis123",
		},
	})
	require.NoError(t, err)
	require.NotNil(t, rdb)
}

func TestSplitAddrsUsedAsSentinelAddrs(t *testing.T) {
	addrs := splitAddrs("sentinel-1:26379, sentinel-2:26379 ,sentinel-3:26379")
	assert.Equal(t, []string{"sentinel-1:26379", "sentinel-2:26379", "sentinel-3:26379"}, addrs)
}
