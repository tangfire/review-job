package job

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/elastic/go-elasticsearch/v8"
	"github.com/go-kratos/kratos/v2/errors"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/segmentio/kafka-go"
	"review-job/internal/conf"
)

// 评价数据流处理任务

// JobWorker 自定义执行job的结构体, 实现transport.Server
type JobWorker struct {
	kafkaReader *kafka.Reader
	esClient    *ESClient
	log         *log.Helper
}

type ESClient struct {
	*elasticsearch.TypedClient
	index string
}

func NewJobWorker(kafkaReader *kafka.Reader, esClient *ESClient, logger log.Logger) *JobWorker {
	return &JobWorker{
		kafkaReader: kafkaReader,
		esClient:    esClient,
		log:         log.NewHelper(logger),
	}
}

func NewKafkaReader(cfg *conf.Kafka) *kafka.Reader {
	// 创建Reader
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers: cfg.Brokers,
		Topic:   cfg.Topic,
		GroupID: cfg.GroupId,
	})
}

func NewESClient(cfg *conf.Elasticsearch) (*ESClient, error) {
	c := elasticsearch.Config{
		Addresses: cfg.Addresses,
	}

	client, err := elasticsearch.NewTypedClient(c)
	if err != nil {
		return nil, err
	}

	return &ESClient{
		TypedClient: client,
		index:       cfg.Index,
	}, nil
}

// TableData 数据库表数据 - 通用结构，可以适配不同表
type TableData struct {
	Schema    string                 `json:"schema"`
	Table     string                 `json:"table"`
	EventType string                 `json:"event_type"`
	Timestamp int64                  `json:"timestamp"`
	Data      map[string]interface{} `json:"data"`
	Before    map[string]interface{} `json:"before,omitempty"` // 用于UPDATE操作，记录变更前的数据
}

// Start kartos程序启动之后调用的方法
// ctx 是kratos框架启动时传入的ctx,是带有退出取消的
func (jw *JobWorker) Start(ctx context.Context) error {
	jw.log.Debug("JobWorker Start...")
	// 1. 从kafka中获取MySQL中的数据变更消息
	// 接收消息

	for {
		m, err := jw.kafkaReader.ReadMessage(ctx)
		if errors.Is(err, context.Canceled) {
			return nil
		}
		if err != nil {
			jw.log.Error("JobWorker ReadMessage error:", err)
			break
		}
		jw.log.Debugf("message at topic/partition/offset %v/%v/%v: %s = %s\n", m.Topic, m.Partition, m.Offset, string(m.Key), string(m.Value))
		// 2. 将完整评价数据写入ES
		msg := &TableData{}
		err = json.Unmarshal(m.Value, msg)
		if err != nil {
			jw.log.Error("JobWorker Unmarshal error:", err)
			continue
		}
		// 补充
		// 实际的业务场景可能需要在这增加一个步骤: 对数据做业务处理
		// 例如: 把两张表的数据合成一个文档写入ES

		if msg.EventType == "INSERT" {
			// 往ES中新增文档
			jw.indexDocument(msg.Data)
		} else {
			// 往ES中更新文档
			jw.updateDocument(msg.Data)
		}
	}

	return nil
}

// Stop kratos结束之后会调用的
func (jw *JobWorker) Stop(context.Context) error {
	jw.log.Debug("JobWorker Stop...")
	// 程序退出前关闭Reader
	return jw.kafkaReader.Close()
}

func (jw *JobWorker) indexDocument(d map[string]interface{}) {
	reviewId := d["review_id"].(string)
	resp, err := jw.esClient.Index(jw.esClient.index).Id(reviewId).Document(d).Do(context.Background())
	if err != nil {
		jw.log.Errorf("indexing document failed, err:%v\n", err)
		return
	}
	jw.log.Debug("resp:%v\n", resp.Result)
}

func (jw *JobWorker) updateDocument(d map[string]interface{}) {
	reviewId := d["review_id"].(string)
	resp, err := jw.esClient.Update(jw.esClient.index, reviewId).
		Doc(d). // 使用结构体变量更新
		Do(context.Background())
	if err != nil {
		fmt.Printf("update document failed, err:%v\n", err)
		return
	}
	fmt.Printf("result:%v\n", resp.Result)
}
