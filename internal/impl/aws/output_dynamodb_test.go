package aws

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

type mockDynamoDB struct {
	dynamoDBAPI
	fn      func(*dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error)
	batchFn func(*dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error)
}

func (m *mockDynamoDB) PutItem(ctx context.Context, params *dynamodb.PutItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	return m.fn(params)
}

func (m *mockDynamoDB) BatchWriteItem(ctx context.Context, params *dynamodb.BatchWriteItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error) {
	return m.batchFn(params)
}

func testDDBOWriter(t *testing.T, conf string) *dynamoDBWriter {
	t.Helper()

	pConf, err := ddboOutputSpec().ParseYAML(conf, nil)
	require.NoError(t, err)

	dConf, err := ddboConfigFromParsed(pConf)
	require.NoError(t, err)

	w, err := newDynamoDBWriter(dConf, service.MockResources())
	require.NoError(t, err)

	return w
}

func TestDynamoDBHappy(t *testing.T) {
	db := testDDBOWriter(t, `
table: FooTable
string_columns:
  id: ${!json("id")}
  content: ${!json("content")}
`)

	var request map[string][]types.WriteRequest

	db.client = &mockDynamoDB{
		fn: func(input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			t.Error("not expected")
			return nil, errors.New("not implemented")
		},
		batchFn: func(input *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			request = input.RequestItems
			return &dynamodb.BatchWriteItemOutput{}, nil
		},
	}

	require.NoError(t, db.WriteBatch(context.Background(), service.MessageBatch{
		service.NewMessage([]byte(`{"id":"foo","content":"foo stuff"}`)),
		service.NewMessage([]byte(`{"id":"bar","content":"bar stuff"}`)),
	}))

	expected := map[string][]types.WriteRequest{
		"FooTable": {
			types.WriteRequest{
				PutRequest: &types.PutRequest{
					Item: map[string]types.AttributeValue{
						"id": &types.AttributeValueMemberS{
							Value: "foo",
						},
						"content": &types.AttributeValueMemberS{
							Value: "foo stuff",
						},
					},
				},
			},
			types.WriteRequest{
				PutRequest: &types.PutRequest{
					Item: map[string]types.AttributeValue{
						"id": &types.AttributeValueMemberS{
							Value: "bar",
						},
						"content": &types.AttributeValueMemberS{
							Value: "bar stuff",
						},
					},
				},
			},
		},
	}

	assert.Equal(t, expected, request)
}

func TestDynamoDBSadToGood(t *testing.T) {
	t.Parallel()

	db := testDDBOWriter(t, `
table: FooTable
string_columns:
  id: ${!json("id")}
  content: ${!json("content")}
backoff:
  max_elapsed_time: 100ms
`)

	var batchRequest []types.WriteRequest
	var requests []*dynamodb.PutItemInput

	db.client = &mockDynamoDB{
		fn: func(input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			requests = append(requests, input)
			return nil, nil
		},
		batchFn: func(input *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			if len(batchRequest) > 0 {
				t.Error("not expected")
				return nil, errors.New("not implemented")
			}
			if request, ok := input.RequestItems["FooTable"]; ok {
				items := make([]types.WriteRequest, len(request))
				copy(items, request)
				batchRequest = items
			} else {
				t.Error("missing FooTable")
			}
			return &dynamodb.BatchWriteItemOutput{}, errors.New("woop")
		},
	}

	require.NoError(t, db.WriteBatch(context.Background(), service.MessageBatch{
		service.NewMessage([]byte(`{"id":"foo","content":"foo stuff"}`)),
		service.NewMessage([]byte(`{"id":"bar","content":"bar stuff"}`)),
		service.NewMessage([]byte(`{"id":"baz","content":"baz stuff"}`)),
	}))

	batchExpected := []types.WriteRequest{
		{
			PutRequest: &types.PutRequest{
				Item: map[string]types.AttributeValue{
					"id":      &types.AttributeValueMemberS{Value: "foo"},
					"content": &types.AttributeValueMemberS{Value: "foo stuff"},
				},
			},
		},
		{
			PutRequest: &types.PutRequest{
				Item: map[string]types.AttributeValue{
					"id":      &types.AttributeValueMemberS{Value: "bar"},
					"content": &types.AttributeValueMemberS{Value: "bar stuff"},
				},
			},
		},
		{
			PutRequest: &types.PutRequest{
				Item: map[string]types.AttributeValue{
					"id":      &types.AttributeValueMemberS{Value: "baz"},
					"content": &types.AttributeValueMemberS{Value: "baz stuff"},
				},
			},
		},
	}

	assert.Equal(t, batchExpected, batchRequest)

	expected := []*dynamodb.PutItemInput{
		{
			TableName: aws.String("FooTable"),
			Item: map[string]types.AttributeValue{
				"id":      &types.AttributeValueMemberS{Value: "foo"},
				"content": &types.AttributeValueMemberS{Value: "foo stuff"},
			},
		},
		{
			TableName: aws.String("FooTable"),
			Item: map[string]types.AttributeValue{
				"id":      &types.AttributeValueMemberS{Value: "bar"},
				"content": &types.AttributeValueMemberS{Value: "bar stuff"},
			},
		},
		{
			TableName: aws.String("FooTable"),
			Item: map[string]types.AttributeValue{
				"id":      &types.AttributeValueMemberS{Value: "baz"},
				"content": &types.AttributeValueMemberS{Value: "baz stuff"},
			},
		},
	}

	assert.Equal(t, expected, requests)
}

func TestDynamoDBSadToGoodBatch(t *testing.T) {
	t.Parallel()

	db := testDDBOWriter(t, `
table: FooTable
string_columns:
  id: ${!json("id")}
  content: ${!json("content")}
`)

	var requests [][]types.WriteRequest

	db.client = &mockDynamoDB{
		fn: func(input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			t.Error("not expected")
			return nil, errors.New("not implemented")
		},
		batchFn: func(input *dynamodb.BatchWriteItemInput) (output *dynamodb.BatchWriteItemOutput, err error) {
			if len(requests) == 0 {
				output = &dynamodb.BatchWriteItemOutput{
					UnprocessedItems: map[string][]types.WriteRequest{
						"FooTable": {
							{
								PutRequest: &types.PutRequest{
									Item: map[string]types.AttributeValue{
										"id":      &types.AttributeValueMemberS{Value: "bar"},
										"content": &types.AttributeValueMemberS{Value: "bar stuff"},
									},
								},
							},
						},
					},
				}
			} else {
				output = &dynamodb.BatchWriteItemOutput{}
			}
			if request, ok := input.RequestItems["FooTable"]; ok {
				items := make([]types.WriteRequest, len(request))
				copy(items, request)
				requests = append(requests, items)
			} else {
				t.Error("missing FooTable")
			}
			return
		},
	}

	require.NoError(t, db.WriteBatch(context.Background(), service.MessageBatch{
		service.NewMessage([]byte(`{"id":"foo","content":"foo stuff"}`)),
		service.NewMessage([]byte(`{"id":"bar","content":"bar stuff"}`)),
		service.NewMessage([]byte(`{"id":"baz","content":"baz stuff"}`)),
	}))

	expected := [][]types.WriteRequest{
		{
			{
				PutRequest: &types.PutRequest{
					Item: map[string]types.AttributeValue{
						"id":      &types.AttributeValueMemberS{Value: "foo"},
						"content": &types.AttributeValueMemberS{Value: "foo stuff"},
					},
				},
			},
			{
				PutRequest: &types.PutRequest{
					Item: map[string]types.AttributeValue{
						"id":      &types.AttributeValueMemberS{Value: "bar"},
						"content": &types.AttributeValueMemberS{Value: "bar stuff"},
					},
				},
			},
			{
				PutRequest: &types.PutRequest{
					Item: map[string]types.AttributeValue{
						"id":      &types.AttributeValueMemberS{Value: "baz"},
						"content": &types.AttributeValueMemberS{Value: "baz stuff"},
					},
				},
			},
		},
		{
			{
				PutRequest: &types.PutRequest{
					Item: map[string]types.AttributeValue{
						"id":      &types.AttributeValueMemberS{Value: "bar"},
						"content": &types.AttributeValueMemberS{Value: "bar stuff"},
					},
				},
			},
		},
	}

	assert.Equal(t, expected, requests)
}

func TestDynamoDBSad(t *testing.T) {
	t.Parallel()

	db := testDDBOWriter(t, `
table: FooTable
string_columns:
  id: ${!json("id")}
  content: ${!json("content")}
`)

	var batchRequest []types.WriteRequest
	var requests []*dynamodb.PutItemInput

	barErr := errors.New("dont like bar")

	db.client = &mockDynamoDB{
		fn: func(input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			if len(requests) < 3 {
				requests = append(requests, input)
			}
			if input.Item["id"].(*types.AttributeValueMemberS).Value == "bar" {
				return nil, barErr
			}
			return nil, nil
		},
		batchFn: func(input *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			if len(batchRequest) > 0 {
				t.Error("not expected")
				return nil, errors.New("not implemented")
			}
			if request, ok := input.RequestItems["FooTable"]; ok {
				items := make([]types.WriteRequest, len(request))
				copy(items, request)
				batchRequest = items
			} else {
				t.Error("missing FooTable")
			}
			return &dynamodb.BatchWriteItemOutput{}, errors.New("woop")
		},
	}

	msg := service.MessageBatch{
		service.NewMessage([]byte(`{"id":"foo","content":"foo stuff"}`)),
		service.NewMessage([]byte(`{"id":"bar","content":"bar stuff"}`)),
		service.NewMessage([]byte(`{"id":"baz","content":"baz stuff"}`)),
	}

	expErr := service.NewBatchError(msg, errors.New("woop"))
	expErr.Failed(1, barErr)
	require.Equal(t, expErr, db.WriteBatch(context.Background(), msg))

	batchExpected := []types.WriteRequest{
		{
			PutRequest: &types.PutRequest{
				Item: map[string]types.AttributeValue{
					"id":      &types.AttributeValueMemberS{Value: "foo"},
					"content": &types.AttributeValueMemberS{Value: "foo stuff"},
				},
			},
		},
		{
			PutRequest: &types.PutRequest{
				Item: map[string]types.AttributeValue{
					"id":      &types.AttributeValueMemberS{Value: "bar"},
					"content": &types.AttributeValueMemberS{Value: "bar stuff"},
				},
			},
		},
		{
			PutRequest: &types.PutRequest{
				Item: map[string]types.AttributeValue{
					"id":      &types.AttributeValueMemberS{Value: "baz"},
					"content": &types.AttributeValueMemberS{Value: "baz stuff"},
				},
			},
		},
	}

	assert.Equal(t, batchExpected, batchRequest)

	expected := []*dynamodb.PutItemInput{
		{
			TableName: aws.String("FooTable"),
			Item: map[string]types.AttributeValue{
				"id":      &types.AttributeValueMemberS{Value: "foo"},
				"content": &types.AttributeValueMemberS{Value: "foo stuff"},
			},
		},
		{
			TableName: aws.String("FooTable"),
			Item: map[string]types.AttributeValue{
				"id":      &types.AttributeValueMemberS{Value: "bar"},
				"content": &types.AttributeValueMemberS{Value: "bar stuff"},
			},
		},
		{
			TableName: aws.String("FooTable"),
			Item: map[string]types.AttributeValue{
				"id":      &types.AttributeValueMemberS{Value: "baz"},
				"content": &types.AttributeValueMemberS{Value: "baz stuff"},
			},
		},
	}

	assert.Equal(t, expected, requests)
}

func TestDynamoDBSadBatch(t *testing.T) {
	t.Parallel()

	db := testDDBOWriter(t, `
table: FooTable
string_columns:
  id: ${!json("id")}
  content: ${!json("content")}
`)

	var requests [][]types.WriteRequest

	db.client = &mockDynamoDB{
		fn: func(input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			t.Error("not expected")
			return nil, errors.New("not implemented")
		},
		batchFn: func(input *dynamodb.BatchWriteItemInput) (output *dynamodb.BatchWriteItemOutput, err error) {
			output = &dynamodb.BatchWriteItemOutput{
				UnprocessedItems: map[string][]types.WriteRequest{
					"FooTable": {
						{
							PutRequest: &types.PutRequest{
								Item: map[string]types.AttributeValue{
									"id":      &types.AttributeValueMemberS{Value: "bar"},
									"content": &types.AttributeValueMemberS{Value: "bar stuff"},
								},
							},
						},
					},
				},
			}
			if len(requests) < 2 {
				if request, ok := input.RequestItems["FooTable"]; ok {
					items := make([]types.WriteRequest, len(request))
					copy(items, request)
					requests = append(requests, items)
				} else {
					t.Error("missing FooTable")
				}
			}
			return
		},
	}

	msg := service.MessageBatch{
		service.NewMessage([]byte(`{"id":"foo","content":"foo stuff"}`)),
		service.NewMessage([]byte(`{"id":"bar","content":"bar stuff"}`)),
		service.NewMessage([]byte(`{"id":"baz","content":"baz stuff"}`)),
	}

	require.Equal(t, errors.New("failed to set 1 items"), db.WriteBatch(context.Background(), msg))

	expected := [][]types.WriteRequest{
		{
			{
				PutRequest: &types.PutRequest{
					Item: map[string]types.AttributeValue{
						"id":      &types.AttributeValueMemberS{Value: "foo"},
						"content": &types.AttributeValueMemberS{Value: "foo stuff"},
					},
				},
			},
			{
				PutRequest: &types.PutRequest{
					Item: map[string]types.AttributeValue{
						"id":      &types.AttributeValueMemberS{Value: "bar"},
						"content": &types.AttributeValueMemberS{Value: "bar stuff"},
					},
				},
			},
			{
				PutRequest: &types.PutRequest{
					Item: map[string]types.AttributeValue{
						"id":      &types.AttributeValueMemberS{Value: "baz"},
						"content": &types.AttributeValueMemberS{Value: "baz stuff"},
					},
				},
			},
		},
		{
			{
				PutRequest: &types.PutRequest{
					Item: map[string]types.AttributeValue{
						"id":      &types.AttributeValueMemberS{Value: "bar"},
						"content": &types.AttributeValueMemberS{Value: "bar stuff"},
					},
				},
			},
		},
	}

	assert.Equal(t, expected, requests)
}

func TestDynamoDBWriteBatchPartialConstructionFailure(t *testing.T) {
	db := testDDBOWriter(t, `
table: FooTable
json_map_columns:
  "": .
`)

	var captured []types.WriteRequest

	db.client = &mockDynamoDB{
		fn: func(input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			t.Error("not expected")
			return nil, errors.New("not implemented")
		},
		batchFn: func(input *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			if request, ok := input.RequestItems["FooTable"]; ok {
				items := make([]types.WriteRequest, len(request))
				copy(items, request)
				captured = items
			} else {
				t.Error("missing FooTable")
			}
			return &dynamodb.BatchWriteItemOutput{}, nil
		},
	}

	err := db.WriteBatch(context.Background(), service.MessageBatch{
		service.NewMessage([]byte(`{"id":"foo","content":"foo stuff"}`)),
		service.NewMessage([]byte(`not-json`)),
		service.NewMessage([]byte(`{"id":"baz","content":"baz stuff"}`)),
	})

	// The successfully-built messages must still have been sent to DynamoDB.
	require.NotNil(t, captured, "batchFn was not called - successfully built messages were dropped")

	expected := []types.WriteRequest{
		{
			PutRequest: &types.PutRequest{
				Item: map[string]types.AttributeValue{
					"id":      &types.AttributeValueMemberS{Value: "foo"},
					"content": &types.AttributeValueMemberS{Value: "foo stuff"},
				},
			},
		},
		{
			PutRequest: &types.PutRequest{
				Item: map[string]types.AttributeValue{
					"id":      &types.AttributeValueMemberS{Value: "baz"},
					"content": &types.AttributeValueMemberS{Value: "baz stuff"},
				},
			},
		},
	}
	assert.Equal(t, expected, captured)

	// The failed message must still be surfaced so the framework nacks it.
	require.Error(t, err)
	var batchErr *service.BatchError
	require.ErrorAs(t, err, &batchErr)
	assert.Equal(t, 1, batchErr.IndexedErrors())
}

func TestDynamoDBWriteBatchAllConstructionFailure(t *testing.T) {
	db := testDDBOWriter(t, `
table: FooTable
json_map_columns:
  "": .
`)

	var batchCalled bool

	db.client = &mockDynamoDB{
		fn: func(input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			t.Error("not expected")
			return nil, errors.New("not implemented")
		},
		batchFn: func(input *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			batchCalled = true
			t.Error("BatchWriteItem should not be called when every message fails construction")
			return &dynamodb.BatchWriteItemOutput{}, nil
		},
	}

	err := db.WriteBatch(context.Background(), service.MessageBatch{
		service.NewMessage([]byte(`not-json`)),
		service.NewMessage([]byte(`also-not-json`)),
	})

	require.Error(t, err)
	assert.False(t, batchCalled)
}

func TestDynamoDBDelete(t *testing.T) {
	db := testDDBOWriter(t, `
table: FooTable
partition_key: id
sort_key: type
string_columns:
  id: ${!json("id")}
  type: ${!json("type")}
delete:
  condition: meta("operation") == "delete"
  partition_key: id
  sort_key: type`)

	var request map[string][]types.WriteRequest

	db.client = &mockDynamoDB{
		batchFn: func(input *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			request = input.RequestItems
			return &dynamodb.BatchWriteItemOutput{}, nil
		},
	}

	msg := service.NewMessage([]byte(`{"id":"foo","type":"bar"}`))
	msg.MetaSet("operation", "delete")

	require.NoError(t, db.WriteBatch(context.Background(), service.MessageBatch{msg}))

	expected := map[string][]types.WriteRequest{
		"FooTable": {
			types.WriteRequest{
				DeleteRequest: &types.DeleteRequest{
					Key: map[string]types.AttributeValue{
						"id":   &types.AttributeValueMemberS{Value: "foo"},
						"type": &types.AttributeValueMemberS{Value: "bar"},
					},
				},
			},
		},
	}

	assert.Equal(t, expected, request)
}

func TestDynamoDBMixedDeleteAndPut(t *testing.T) {
	db := testDDBOWriter(t, `
table: FooTable
string_columns:
  id: ${!json("id")}
  type: ${!json("type")}
  content: ${!json("content")}
delete:
  condition: meta("operation") == "delete"
  partition_key: id
  sort_key: type
`)

	var request map[string][]types.WriteRequest

	db.client = &mockDynamoDB{
		batchFn: func(input *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			request = input.RequestItems
			return &dynamodb.BatchWriteItemOutput{}, nil
		},
	}

	msgDel := service.NewMessage([]byte(`{"id":"foo","type":"bar","content":"should be ignored"}`))
	msgDel.MetaSet("operation", "delete")
	msgPut := service.NewMessage([]byte(`{"id":"baz","type":"qux","content":"hello world"}`))

	require.NoError(t, db.WriteBatch(context.Background(), service.MessageBatch{msgDel, msgPut}))

	expected := map[string][]types.WriteRequest{
		"FooTable": {
			types.WriteRequest{
				DeleteRequest: &types.DeleteRequest{
					Key: map[string]types.AttributeValue{
						"id":   &types.AttributeValueMemberS{Value: "foo"},
						"type": &types.AttributeValueMemberS{Value: "bar"},
					},
				},
			},
			types.WriteRequest{
				PutRequest: &types.PutRequest{
					Item: map[string]types.AttributeValue{
						"id":      &types.AttributeValueMemberS{Value: "baz"},
						"type":    &types.AttributeValueMemberS{Value: "qux"},
						"content": &types.AttributeValueMemberS{Value: "hello world"},
					},
				},
			},
		},
	}

	assert.Equal(t, expected, request)
}

func TestDynamoDBDeleteJSONMapColumns(t *testing.T) {
	db := testDDBOWriter(t, `
table: FooTable
partition_key: id
sort_key: type
json_map_columns:
  id: id
  type: type
delete:
  condition: meta("operation") == "delete"
  partition_key: id
  sort_key: type`)

	var request map[string][]types.WriteRequest

	db.client = &mockDynamoDB{
		batchFn: func(input *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			request = input.RequestItems
			return &dynamodb.BatchWriteItemOutput{}, nil
		},
	}

	msg := service.NewMessage([]byte(`{"id":"foo","type":"bar"}`))
	msg.MetaSet("operation", "delete")

	require.NoError(t, db.WriteBatch(context.Background(), service.MessageBatch{msg}))

	expected := map[string][]types.WriteRequest{
		"FooTable": {
			types.WriteRequest{
				DeleteRequest: &types.DeleteRequest{
					Key: map[string]types.AttributeValue{
						"id":   &types.AttributeValueMemberS{Value: "foo"},
						"type": &types.AttributeValueMemberS{Value: "bar"},
					},
				},
			},
		},
	}

	assert.Equal(t, expected, request)
}

func TestAnyToAttributeValue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		input      any
		numbersAsN bool
		expected   types.AttributeValue
	}{
		{
			name:       "json number integer maps to N when numbers_as_n enabled",
			input:      json.Number("98"),
			numbersAsN: true,
			expected:   &types.AttributeValueMemberN{Value: "98"},
		},
		{
			name:       "json number float maps to N preserving precision when numbers_as_n enabled",
			input:      json.Number("42.8"),
			numbersAsN: true,
			expected:   &types.AttributeValueMemberN{Value: "42.8"},
		},
		{
			name:       "json number integer maps to S when numbers_as_n disabled",
			input:      json.Number("98"),
			numbersAsN: false,
			expected:   &types.AttributeValueMemberS{Value: "98"},
		},
		{
			name:       "json number float maps to S when numbers_as_n disabled",
			input:      json.Number("42.8"),
			numbersAsN: false,
			expected:   &types.AttributeValueMemberS{Value: "42.8"},
		},
		{
			name:     "plain string maps to S",
			input:    "hello",
			expected: &types.AttributeValueMemberS{Value: "hello"},
		},
		{
			name:     "bool maps to BOOL",
			input:    true,
			expected: &types.AttributeValueMemberBOOL{Value: true},
		},
		{
			name: "nested map with numeric leaf maps to M containing N when numbers_as_n enabled",
			input: map[string]any{
				"qty": json.Number("5"),
			},
			numbersAsN: true,
			expected: &types.AttributeValueMemberM{
				Value: map[string]types.AttributeValue{
					"qty": &types.AttributeValueMemberN{Value: "5"},
				},
			},
		},
		{
			name: "nested map with numeric leaf maps to M containing S when numbers_as_n disabled",
			input: map[string]any{
				"qty": json.Number("5"),
			},
			numbersAsN: false,
			expected: &types.AttributeValueMemberM{
				Value: map[string]types.AttributeValue{
					"qty": &types.AttributeValueMemberS{Value: "5"},
				},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.expected, anyToAttributeValue(test.input, test.numbersAsN))
		})
	}
}

func TestDynamoDBJSONNumberType(t *testing.T) {
	t.Parallel()

	runWithConfig := func(t *testing.T, conf string) map[string][]types.WriteRequest {
		t.Helper()

		db := testDDBOWriter(t, conf)

		var request map[string][]types.WriteRequest

		db.client = &mockDynamoDB{
			fn: func(input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
				t.Error("not expected")
				return nil, errors.New("not implemented")
			},
			batchFn: func(input *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
				request = input.RequestItems
				return &dynamodb.BatchWriteItemOutput{}, nil
			},
		}

		require.NoError(t, db.WriteBatch(context.Background(), service.MessageBatch{
			service.NewMessage([]byte(`{"id":"foo","qty":42}`)),
		}))

		return request
	}

	t.Run("default preserves S", func(t *testing.T) {
		t.Parallel()
		request := runWithConfig(t, `
table: FooTable
json_map_columns:
  id: id
  qty: qty
`)
		expected := map[string][]types.WriteRequest{
			"FooTable": {
				types.WriteRequest{
					PutRequest: &types.PutRequest{
						Item: map[string]types.AttributeValue{
							"id":  &types.AttributeValueMemberS{Value: "foo"},
							"qty": &types.AttributeValueMemberS{Value: "42"},
						},
					},
				},
			},
		}
		assert.Equal(t, expected, request)
	})

	t.Run("number stores N", func(t *testing.T) {
		t.Parallel()
		request := runWithConfig(t, `
table: FooTable
json_number_type: number
json_map_columns:
  id: id
  qty: qty
`)
		expected := map[string][]types.WriteRequest{
			"FooTable": {
				types.WriteRequest{
					PutRequest: &types.PutRequest{
						Item: map[string]types.AttributeValue{
							"id":  &types.AttributeValueMemberS{Value: "foo"},
							"qty": &types.AttributeValueMemberN{Value: "42"},
						},
					},
				},
			},
		}
		assert.Equal(t, expected, request)
	})
}

func TestDynamoDBDeleteMixedJSONMapColumns(t *testing.T) {
	db := testDDBOWriter(t, `
table: FooTable
partition_key: id
sort_key: type
json_map_columns:
  id: id
  type: type
delete:
  condition: meta("operation") == "delete"
  partition_key: id
  sort_key: type`)

	var request map[string][]types.WriteRequest

	db.client = &mockDynamoDB{
		batchFn: func(input *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			request = input.RequestItems
			return &dynamodb.BatchWriteItemOutput{}, nil
		},
	}

	msg := service.NewMessage([]byte(`{"id":"foo","type":"bar"}`))
	msg.MetaSet("operation", "delete")

	require.NoError(t, db.WriteBatch(context.Background(), service.MessageBatch{msg}))

	expected := map[string][]types.WriteRequest{
		"FooTable": {
			types.WriteRequest{
				DeleteRequest: &types.DeleteRequest{
					Key: map[string]types.AttributeValue{
						"id":   &types.AttributeValueMemberS{Value: "foo"},
						"type": &types.AttributeValueMemberS{Value: "bar"},
					},
				},
			},
		},
	}

	assert.Equal(t, expected, request)
}

func TestDynamoDBWriteBatchConstructionAndWriteFailures(t *testing.T) {
	t.Parallel()

	db := testDDBOWriter(t, `
table: FooTable
json_map_columns:
  "": .
backoff:
  max_elapsed_time: 100ms
`)

	var puts []*dynamodb.PutItemInput

	db.client = &mockDynamoDB{
		fn: func(input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			puts = append(puts, input)
			return nil, nil
		},
		batchFn: func(input *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			return nil, errors.New("batch broke")
		},
	}

	// One message fails construction; the initial batch write fails, driving
	// the good messages through the individual retry path, which succeeds.
	// The loop must converge (construction failures never enter its
	// convergence check) and the returned error must still index the
	// construction failure so that message is nacked.
	err := db.WriteBatch(context.Background(), service.MessageBatch{
		service.NewMessage([]byte(`{"id":"foo"}`)),
		service.NewMessage([]byte(`not-json`)),
		service.NewMessage([]byte(`{"id":"baz"}`)),
	})

	require.Len(t, puts, 2)

	require.Error(t, err)
	var batchErr *service.BatchError
	require.ErrorAs(t, err, &batchErr)
	assert.Equal(t, 1, batchErr.IndexedErrors())
}

func TestDynamoDBPutJSONMapColumnsMissingPath(t *testing.T) {
	db := testDDBOWriter(t, `
table: FooTable
omit_if_empty: true
json_map_columns:
  id: id
  category: meta.category`)

	var request map[string][]types.WriteRequest

	db.client = &mockDynamoDB{
		batchFn: func(input *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			request = input.RequestItems
			return &dynamodb.BatchWriteItemOutput{}, nil
		},
	}

	// With `omit_if_empty: true`, the `meta.category` path is absent from the
	// document, so its column must not be populated (rather than written as a
	// NULL attribute).
	msg := service.NewMessage([]byte(`{"id":"foo"}`))

	require.NoError(t, db.WriteBatch(context.Background(), service.MessageBatch{msg}))

	expected := map[string][]types.WriteRequest{
		"FooTable": {
			types.WriteRequest{
				PutRequest: &types.PutRequest{
					Item: map[string]types.AttributeValue{
						"id": &types.AttributeValueMemberS{Value: "foo"},
					},
				},
			},
		},
	}

	assert.Equal(t, expected, request)
}

func TestDynamoDBPutJSONMapColumnsMissingPathDefault(t *testing.T) {
	db := testDDBOWriter(t, `
table: FooTable
json_map_columns:
  id: id
  category: meta.category`)

	var request map[string][]types.WriteRequest

	db.client = &mockDynamoDB{
		batchFn: func(input *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			request = input.RequestItems
			return &dynamodb.BatchWriteItemOutput{}, nil
		},
	}

	// With the default (`omit_if_empty: false`), the absent `meta.category`
	// path is written as a NULL attribute, preserving the legacy behaviour.
	msg := service.NewMessage([]byte(`{"id":"foo"}`))

	require.NoError(t, db.WriteBatch(context.Background(), service.MessageBatch{msg}))

	expected := map[string][]types.WriteRequest{
		"FooTable": {
			types.WriteRequest{
				PutRequest: &types.PutRequest{
					Item: map[string]types.AttributeValue{
						"id":       &types.AttributeValueMemberS{Value: "foo"},
						"category": &types.AttributeValueMemberNULL{Value: true},
					},
				},
			},
		},
	}

	assert.Equal(t, expected, request)
}

func TestDynamoDBPerMessageStringColumnsAcrossPutsAndDeletes(t *testing.T) {
	db := testDDBOWriter(t, `
table: FooTable
string_columns:
  id: ${!json("id")}
  type: ${!json("type")}
  content: ${!json("content")}
delete:
  condition: meta("operation") == "delete"
  partition_key: id
  sort_key: type
`)

	var request map[string][]types.WriteRequest

	db.client = &mockDynamoDB{
		batchFn: func(input *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			request = input.RequestItems
			return &dynamodb.BatchWriteItemOutput{}, nil
		},
	}

	newMsg := func(body, op string) *service.Message {
		m := service.NewMessage([]byte(body))
		m.MetaSet("operation", op)
		return m
	}

	require.NoError(t, db.WriteBatch(context.Background(), service.MessageBatch{
		newMsg(`{"id":"id0","type":"t0","content":"c0"}`, "put"),
		newMsg(`{"id":"id1","type":"t1","content":"c1"}`, "delete"),
		newMsg(`{"id":"id2","type":"t2","content":"c2"}`, "delete"),
		newMsg(`{"id":"id3","type":"t3","content":"c3"}`, "put"),
	}))

	s := func(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }

	assert.Equal(t, map[string][]types.WriteRequest{
		"FooTable": {
			{PutRequest: &types.PutRequest{Item: map[string]types.AttributeValue{
				"id": s("id0"), "type": s("t0"), "content": s("c0"),
			}}},
			{DeleteRequest: &types.DeleteRequest{Key: map[string]types.AttributeValue{
				"id": s("id1"), "type": s("t1"),
			}}},
			{DeleteRequest: &types.DeleteRequest{Key: map[string]types.AttributeValue{
				"id": s("id2"), "type": s("t2"),
			}}},
			{PutRequest: &types.PutRequest{Item: map[string]types.AttributeValue{
				"id": s("id3"), "type": s("t3"), "content": s("c3"),
			}}},
		},
	}, request)
}
