package doris_streamload

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"
)

// MockStreamLoadClient 用于测试的模拟客户端
type MockStreamLoadClient struct {
	loadFunc func(data []byte) (*StreamLoadResponse, error)
}

func (m *MockStreamLoadClient) Load(data []byte) (*StreamLoadResponse, error) {
	if m.loadFunc != nil {
		return m.loadFunc(data)
	}
	// 默认成功响应
	return &StreamLoadResponse{
		Status:           "Success",
		Label:            "test_label",
		LoadBytes:        len(data),
		NumberLoadedRows: 1,
		LoadTimeMs:       100,
	}, nil
}

// Ensure MockStreamLoadClient implements Client interface
var _ Client = (*MockStreamLoadClient)(nil)

func TestNewCollect(t *testing.T) {
	mockClient := &MockStreamLoadClient{}

	collect := NewCollect(mockClient)

	if collect == nil {
		t.Fatal("Expected collect to be created, got nil")
	}

	if collect.client != mockClient {
		t.Error("Expected collect to have the provided client")
	}

	if collect.maxSize != 1000 {
		t.Errorf("Expected default maxSize to be 1000, got %d", collect.maxSize)
	}

	if collect.maxBytes != 10*1024*1024 {
		t.Errorf("Expected default maxBytes to be 10MB, got %d", collect.maxBytes)
	}

	if err := collect.Close(); err != nil {
		t.Errorf("Expected close error to be nil, got %v", err)
	}
}

func TestCollectWithOptions(t *testing.T) {
	mockClient := &MockStreamLoadClient{}

	callbackCalled := false
	callbackErr := error(nil)

	collect := NewCollect(mockClient,
		WithMaxSize(500),
		WithMaxBytes(5*1024*1024), // 5MB
		WithCallback(func(err error) {
			callbackCalled = true
			callbackErr = err
		}),
	)

	if collect.maxSize != 500 {
		t.Errorf("Expected maxSize to be 500, got %d", collect.maxSize)
	}

	if collect.maxBytes != 5*1024*1024 {
		t.Errorf("Expected maxBytes to be 5MB, got %d", collect.maxBytes)
	}

	// 测试回调是否被调用
	testData := map[string]interface{}{"id": 1, "name": "test"}
	err := collect.Add(testData)
	if err != nil {
		t.Fatalf("Failed to add data: %v", err)
	}

	// 手动调用Flush触发回调
	err = collect.Flush()
	if err != nil {
		t.Fatalf("Failed to flush: %v", err)
	}

	if !callbackCalled {
		t.Error("Expected callback to be called")
	}

	if callbackErr != nil {
		t.Errorf("Expected callback error to be nil, got %v", callbackErr)
	}

	if err = collect.Close(); err != nil {
		t.Errorf("Expected close error to be nil, got %v", err)
	}
}

func TestCollectAddAndLen(t *testing.T) {
	mockClient := &MockStreamLoadClient{}
	collect := NewCollect(mockClient)

	initialLen := collect.Len()
	if initialLen != 0 {
		t.Errorf("Expected initial length to be 0, got %d", initialLen)
	}

	testData := []map[string]interface{}{
		{"id": 1, "name": "test1"},
		{"id": 2, "name": "test2"},
		{"id": 3, "name": "test3"},
	}

	for i, data := range testData {
		err := collect.Add(data)
		if err != nil {
			t.Fatalf("Failed to add data at index %d: %v", i, err)
		}

		expectedLen := i + 1
		actualLen := collect.Len()
		if actualLen != expectedLen {
			t.Errorf("Expected length to be %d after adding item %d, got %d", expectedLen, i, actualLen)
		}
	}

	if err := collect.Close(); err != nil {
		t.Errorf("Expected close error to be nil, got %v", err)
	}
}

func TestCollectSize(t *testing.T) {
	mockClient := &MockStreamLoadClient{}
	collect := NewCollect(mockClient)

	initialSize := collect.Size()
	if initialSize != 0 {
		t.Errorf("Expected initial size to be 0, got %d", initialSize)
	}

	testData := map[string]interface{}{"id": 1, "name": "test", "value": 123}
	err := collect.Add(testData)
	if err != nil {
		t.Fatalf("Failed to add data: %v", err)
	}

	sizeAfterAdd := collect.Size()
	if sizeAfterAdd <= 0 {
		t.Errorf("Expected size to be greater than 0 after adding data, got %d", sizeAfterAdd)
	}

	if err = collect.Close(); err != nil {
		t.Errorf("Expected close error to be nil, got %v", err)
	}
}

func TestCollectFlush(t *testing.T) {
	mockClient := &MockStreamLoadClient{
		loadFunc: func(data []byte) (*StreamLoadResponse, error) {
			return &StreamLoadResponse{
				Status: "Success",
				Label:  "test_label",
			}, nil
		},
	}

	collect := NewCollect(mockClient)

	testData := map[string]interface{}{"id": 1, "name": "test"}
	err := collect.Add(testData)
	if err != nil {
		t.Fatalf("Failed to add data: %v", err)
	}

	if collect.Len() != 1 {
		t.Errorf("Expected length to be 1 before flush, got %d", collect.Len())
	}

	err = collect.Flush()
	if err != nil {
		t.Fatalf("Failed to flush: %v", err)
	}

	if collect.Len() != 0 {
		t.Errorf("Expected length to be 0 after flush, got %d", collect.Len())
	}

	if collect.Size() != 0 {
		t.Errorf("Expected size to be 0 after flush, got %d", collect.Size())
	}

	if err = collect.Close(); err != nil {
		t.Errorf("Expected close error to be nil, got %v", err)
	}
}

func TestCollectClose(t *testing.T) {
	mockClient := &MockStreamLoadClient{
		loadFunc: func(data []byte) (*StreamLoadResponse, error) {
			return &StreamLoadResponse{
				Status: "Success",
				Label:  "test_label",
			}, nil
		},
	}

	collect := NewCollect(mockClient)

	testData := map[string]interface{}{"id": 1, "name": "test"}
	err := collect.Add(testData)
	if err != nil {
		t.Fatalf("Failed to add data: %v", err)
	}

	if collect.Len() != 1 {
		t.Errorf("Expected length to be 1 before close, got %d", collect.Len())
	}

	err = collect.Close()
	if err != nil {
		t.Fatalf("Failed to close: %v", err)
	}

	if collect.Len() != 0 {
		t.Errorf("Expected length to be 0 after close, got %d", collect.Len())
	}
}

func TestCollectTicker(t *testing.T) {
	mockClient := &MockStreamLoadClient{
		loadFunc: func(data []byte) (*StreamLoadResponse, error) {
			return &StreamLoadResponse{
				Status: "Success",
				Label:  "test_label",
			}, nil
		},
	}

	collect := NewCollect(mockClient, WithAutoFlushInterval(time.Second*5))

	testData := map[string]interface{}{"id": 1, "name": "test"}
	err := collect.Add(testData)
	if err != nil {
		t.Fatalf("Failed to add data: %v", err)
	}

	if collect.Len() != 1 {
		t.Errorf("Expected length to be 1 before close, got %d", collect.Len())
	}

	time.Sleep(time.Second * 6)

	err = collect.Close()
	if err != nil {
		t.Fatalf("Failed to close: %v", err)
	}

	if collect.Len() != 0 {
		t.Errorf("Expected length to be 0 after close, got %d", collect.Len())
	}
}

func TestCollectAddExceedsSizeLimit(t *testing.T) {
	mockClient := &MockStreamLoadClient{}
	collect := NewCollect(mockClient, WithMaxSize(2)) // 最大2条

	testData := []map[string]interface{}{
		{"id": 1, "name": "test1"},
		{"id": 2, "name": "test2"},
		{"id": 3, "name": "test3"}, // 这个会超过限制
	}

	// 前两个应该能添加成功
	for i := 0; i < 2; i++ {
		err := collect.Add(testData[i])
		if err != nil {
			t.Fatalf("Failed to add data at index %d: %v", i, err)
		}
	}

	// 第三个应该失败
	err := collect.Add(testData[2])
	if err == nil {
		t.Error("Expected error when adding data that exceeds size limit, got nil")
	}

	if err = collect.Close(); err != nil {
		t.Errorf("Expected close error to be nil, got %v", err)
	}
}

func TestCollectWithFailureCallback(t *testing.T) {
	expectedError := errors.New("mock load error")
	mockClient := &MockStreamLoadClient{
		loadFunc: func(data []byte) (*StreamLoadResponse, error) {
			return nil, expectedError
		},
	}

	callbackErr := error(nil)
	collect := NewCollect(mockClient,
		WithCallback(func(err error) {
			callbackErr = err
		}),
	)

	testData := map[string]interface{}{"id": 1, "name": "test"}
	err := collect.Add(testData)
	if err != nil {
		t.Fatalf("Failed to add data: %v", err)
	}

	err = collect.Flush()
	if err == nil {
		t.Error("Expected flush to return error")
	}

	if callbackErr == nil {
		t.Error("Expected callback to be called with error")
	}

	if callbackErr.Error() != expectedError.Error() {
		t.Errorf("Expected callback error to be '%v', got '%v'", expectedError, callbackErr)
	}

	if err = collect.Close(); err != nil {
		t.Errorf("Expected close error to be nil, got %v", err)
	}
}

func TestCollectWithRealData(t *testing.T) {
	conf := &Config{
		Host:     "localhost",
		Port:     "8310",
		Database: "test",
		Table:    "test_table",
		Username: "root",
		Password: "root",
		Label:    fmt.Sprintf("test_device_%d", time.Now().UnixMilli()),
	}
	client, err := NewStreamLoadClient(conf)
	if err != nil {
		t.Fatalf("Failed to create StreamLoadClient: %v", err)
	}
	collect := NewCollect(client)
	defer collect.Close()

	str := `[{"device_id":"N1hbs0mFp8mXP9h4VfZpA8A1pqYkWIw8","release":2,"area_code":"CHN","env":"pro","partner_id":373701001,"app_version":"","server_id":"40084","cch_id":"522","app_id":"102209","device_reg_at":"2026-02-04T19: 56: 54.26+08: 00","openid":"DjQwt484","role_id":"61956084","role_name":"摸金校尉DjQw","last_login_at":"2026-02-04T19: 56: 54.26+08: 00","login_days":1,"client_ip":"39.144.240.117","country":"中国","province":"福建省","city":"福州市","area":"CN","platform":"android","quality":0,"ext":null,"created_at":"2026-02-04T19: 56: 54.288712161+08: 00","updated_at":"2026-02-04T19: 57: 31.7066699+08: 00"},{"device_id":"xuVtYhRTgsGEdTvYBB6I8O50WuPNkt4c","release":2,"area_code":"CHN","env":"pro","partner_id":373701001,"app_version":"","server_id":"40064","cch_id":"522","app_id":"102209","device_reg_at":"2026-02-04T19: 56: 53.661+08: 00","openid":"AqEbgZ64","role_id":"61956064","role_name":"摸金校尉AqEb","last_login_at":"2026-02-04T19: 56: 53.661+08: 00","login_days":1,"client_ip":"223.246.52.231","country":"中国","province":"","city":"","area":"CN","platform":"android","quality":0,"ext":null,"created_at":"2026-02-04T19: 56: 53.765523798+08: 00","updated_at":"2026-02-04T19: 57: 31.7061386+08: 00"},{"device_id":"A4QqYVxkig4R8UIfa3NXFB8mqpyyrC7Y","release":2,"area_code":"CHN","env":"pro","partner_id":373701001,"app_version":"","server_id":"40097","cch_id":"222","app_id":"102209","device_reg_at":"2026-02-04T19: 56: 54.911+08: 00","openid":"qD2oKU97","role_id":"61956097","role_name":"摸金校尉qD2o","last_login_at":"2026-02-04T19: 56: 54.911+08: 00","login_days":1,"client_ip":"14.106.206.157","country":"中国","province":"重庆","city":"重庆市","area":"CN","platform":"android","quality":0,"ext":null,"created_at":"2026-02-04T19: 56: 54.930190728+08: 00","updated_at":"2026-02-04T19: 57: 31.7067246+08: 00"},{"device_id":"Ab68YNMt1C7675DZS317fiYSMKA1sfU4","release":2,"area_code":"CHN","env":"pro","partner_id":373701001,"app_version":"","server_id":"40082","cch_id":"185","app_id":"102209","device_reg_at":"2026-02-04T19: 56: 54.16+08: 00","openid":"z4s1Vi82","role_id":"61956082","role_name":"摸金校尉z4s1","last_login_at":"2026-02-04T19: 56: 54.16+08: 00","login_days":1,"client_ip":"223.104.122.211","country":"中国","province":"湖北省","city":"武汉","area":"CN","platform":"android","quality":0,"ext":null,"created_at":"2026-02-04T19: 56: 54.186101231+08: 00","updated_at":"2026-02-04T19: 57: 31.7062242+08: 00"},{"device_id":"pD6OpB1HDxuLKhToTXWXk0IoD6dJwu8A","release":2,"area_code":"CHN","env":"pro","partner_id":373701001,"app_version":"","server_id":"40056","cch_id":"392","app_id":"102209","device_reg_at":"2026-02-04T19: 56: 53.66+08: 00","openid":"QdC0TX56","role_id":"61956056","role_name":"摸金校尉QdC0","last_login_at":"2026-02-04T19: 56: 53.66+08: 00","login_days":1,"client_ip":"61.242.135.20","country":"中国","province":"上海","city":"上海","area":"CN","platform":"android","quality":0,"ext":null,"created_at":"2026-02-04T19: 56: 53.737162263+08: 00","updated_at":"2026-02-04T19: 57: 31.7061756+08: 00"},{"device_id":"Al4cIOLFaG6Ex6HrzK1a4JCrH0FK4g1Z","release":2,"area_code":"CHN","env":"pro","partner_id":373701001,"app_version":"","server_id":"40054","cch_id":"222","app_id":"102209","device_reg_at":"2026-02-04T19: 56: 53.66+08: 00","openid":"3V3NIZ54","role_id":"61956054","role_name":"摸金校尉3V3N","last_login_at":"2026-02-04T19: 56: 53.66+08: 00","login_days":1,"client_ip":"223.104.114.54","country":"中国","province":"","city":"","area":"CN","platform":"android","quality":0,"ext":null,"created_at":"2026-02-04T19: 56: 53.724237729+08: 00","updated_at":"2026-02-04T19: 57: 31.7059821+08: 00"},{"device_id":"uCdUzmJs0q5iq8Pue8anKPzv037gpMWi","release":2,"area_code":"CHN","env":"pro","partner_id":373701001,"app_version":"","server_id":"40086","cch_id":"392","app_id":"102209","device_reg_at":"2026-02-04T19: 56: 54.361+08: 00","openid":"w15B3586","role_id":"61956086","role_name":"摸金校尉w15B","last_login_at":"2026-02-04T19: 56: 54.361+08: 00","login_days":1,"client_ip":"114.96.205.47","country":"中国","province":"广东","city":"深圳","area":"CN","platform":"android","quality":0,"ext":null,"created_at":"2026-02-04T19: 56: 54.405448723+08: 00","updated_at":"2026-02-04T19: 57: 31.7066607+08: 00"}]`

	var testData []map[string]interface{}
	err = json.Unmarshal([]byte(str), &testData)
	if err != nil {
		t.Fatalf("Failed to unmarshal JSON: %v", err)
	}

	for i, datum := range testData {
		err := collect.Add(datum)
		if err != nil {
			t.Fatalf("Failed to add data at index %d: %v", i, err)
		}
	}
	if err := collect.Close(); err != nil {
		t.Errorf("Expected close error to be nil, got %v", err)
	}
}
