package kinesis

// PutRecord writes one record to the stream with the ARN, for publishers
// inside the emulator such as EventBridge, and returns the shard it went to
// and its sequence number. It validates the record as the API does.
func (s *Service) PutRecord(streamARN string, data []byte, partitionKey string) (shardID, sequenceNumber string, err error) {
	out, err := s.putRecord(putRecordInput{streamRef: streamRef{StreamARN: streamARN}, Data: data, PartitionKey: partitionKey})
	if err != nil {
		return "", "", err
	}
	result, _ := out.(map[string]string)
	return result["ShardId"], result["SequenceNumber"], nil
}
