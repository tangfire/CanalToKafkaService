package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/segmentio/kafka-go"
	"github.com/withlin/canal-go/client"
	pbe "github.com/withlin/canal-go/protocol/entry"
	"google.golang.org/protobuf/proto"
	"log"
	"os"
	"time"
)

var (
	kafkaBrokers = []string{"localhost:9092", "localhost:9093", "localhost:9094"}
	kafkaTopic   = "canal-data"
)

func main() {

	// 192.168.199.17 替换成你的canal server的地址
	// example 替换成-e canal.destinations=example 你自己定义的名字
	connector := client.NewSimpleCanalConnector("127.0.0.1", 11111, "root", "8888.216", "example", 60000, 60*60*1000)
	err := connector.Connect()
	if err != nil {
		log.Println(err)
		os.Exit(1)
	}

	// https://github.com/alibaba/canal/wiki/AdminGuide
	//mysql 数据解析关注的表，Perl正则表达式.
	//
	//多个正则之间以逗号(,)分隔，转义符需要双斜杠(\\)
	//
	//常见例子：
	//
	//  1.  所有表：.*   or  .*\\..*
	//	2.  canal schema下所有表： canal\\..*
	//	3.  canal下的以canal打头的表：canal\\.canal.*
	//	4.  canal schema下的一张表：canal\\.test1
	//  5.  多个规则组合使用：canal\\..*,mysql.test1,mysql.test2 (逗号分隔)

	err = connector.Subscribe(".*\\..*")
	if err != nil {
		log.Println(err)
		os.Exit(1)
	}

	kafkaWriter := &kafka.Writer{
		Addr:         kafka.TCP(kafkaBrokers...),
		Topic:        kafkaTopic,
		Balancer:     &kafka.LeastBytes{}, // 指定分区的balancer模式为最小字节分布
		RequiredAcks: kafka.RequireAll,    // ack模式
		Async:        true,                // 异步
	}

	defer kafkaWriter.Close()

	fmt.Println("开始监听Canal数据并发送到Kafka...")

	for {

		message, err := connector.Get(100, nil, nil)
		if err != nil {
			log.Println(err)
			os.Exit(1)
		}
		batchId := message.Id
		if batchId == -1 || len(message.Entries) <= 0 {
			time.Sleep(300 * time.Millisecond)
			//fmt.Println("===没有数据了===")
			continue
		}

		processEntriesToKafka(message.Entries, kafkaWriter)

	}
}

func processEntriesToKafka(entrys []pbe.Entry, writer *kafka.Writer) {
	for _, entry := range entrys {
		if entry.GetEntryType() == pbe.EntryType_TRANSACTIONBEGIN || entry.GetEntryType() == pbe.EntryType_TRANSACTIONEND {
			continue
		}
		rowChange := new(pbe.RowChange)

		err := proto.Unmarshal(entry.GetStoreValue(), rowChange)
		checkError(err)
		if rowChange != nil {
			eventType := rowChange.GetEventType()
			header := entry.GetHeader()
			fmt.Println(fmt.Sprintf("================> binlog[%s : %d],name[%s,%s], eventType: %s", header.GetLogfileName(), header.GetLogfileOffset(), header.GetSchemaName(), header.GetTableName(), header.GetEventType()))
			for _, rowData := range rowChange.GetRowDatas() {
				tableData := &TableData{
					Schema:    header.GetSchemaName(),
					Table:     header.GetTableName(),
					EventType: eventType.String(),
					Timestamp: time.Now().Unix(),
				}

				switch eventType {
				case pbe.EventType_DELETE:
					tableData.Data = columnsToMap(rowData.GetBeforeColumns())
				case pbe.EventType_INSERT:
					tableData.Data = columnsToMap(rowData.GetAfterColumns())
				case pbe.EventType_UPDATE:
					tableData.Data = columnsToMap(rowData.GetAfterColumns())
					tableData.Before = columnsToMap(rowData.GetBeforeColumns())
				}
				// 发送到Kafka
				sendToKafka(tableData, writer)
			}
		}
	}
}

// 将列数据转换为Map
func columnsToMap(columns []*pbe.Column) map[string]interface{} {
	result := make(map[string]interface{})
	for _, col := range columns {
		// 处理不同的数据类型
		value := col.GetValue()
		// 如果值为空，设置为nil
		if value == "" {
			result[col.GetName()] = nil
		} else {
			// 这里可以根据col.GetMysqlType()进行更精确的类型转换
			// 目前先简单处理，都存为字符串
			result[col.GetName()] = value
		}
	}
	return result
}

// 发送数据到Kafka
func sendToKafka(data *TableData, writer *kafka.Writer) {
	// 序列化为JSON
	jsonData, err := json.Marshal(data)
	if err != nil {
		log.Printf("JSON Marshal error:%v", err)
		return
	}

	// 发送到Kafka
	err = writer.WriteMessages(context.Background(),
		kafka.Message{
			Key:   []byte(fmt.Sprintf("%s.%s", data.Schema, data.Table)),
			Value: jsonData,
		},
	)
	if err != nil {
		log.Fatal("failed to write messages:", err)
	}

}

func printEntry(entrys []pbe.Entry) {

	for _, entry := range entrys {
		if entry.GetEntryType() == pbe.EntryType_TRANSACTIONBEGIN || entry.GetEntryType() == pbe.EntryType_TRANSACTIONEND {
			continue
		}
		rowChange := new(pbe.RowChange)

		err := proto.Unmarshal(entry.GetStoreValue(), rowChange)
		checkError(err)
		if rowChange != nil {
			eventType := rowChange.GetEventType()
			header := entry.GetHeader()
			fmt.Println(fmt.Sprintf("================> binlog[%s : %d],name[%s,%s], eventType: %s", header.GetLogfileName(), header.GetLogfileOffset(), header.GetSchemaName(), header.GetTableName(), header.GetEventType()))

			for _, rowData := range rowChange.GetRowDatas() {
				if eventType == pbe.EventType_DELETE {
					printColumn(rowData.GetBeforeColumns())
				} else if eventType == pbe.EventType_INSERT {
					printColumn(rowData.GetAfterColumns())
				} else {
					fmt.Println("-------> before")
					printColumn(rowData.GetBeforeColumns())
					fmt.Println("-------> after")
					printColumn(rowData.GetAfterColumns())
				}
			}
		}
	}
}

func printColumn(columns []*pbe.Column) {
	for _, col := range columns {
		fmt.Println(fmt.Sprintf("%s : %s  update= %t", col.GetName(), col.GetValue(), col.GetUpdated()))
	}
}

func checkError(err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "Fatal error: %s", err.Error())
		os.Exit(1)
	}
}
