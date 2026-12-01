// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pubsub

import (
	"fmt"
	"time"

	ipubsub "cloud.google.com/go/internal/pubsub"
	pb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
)

// Message represents a Pub/Sub message.
//
// Message can be passed to Publisher.Publish for publishing.
//
// If received in the callback passed to [Subscriber.Receive], client code must
// call Message.Ack or Message.Nack (or Message.AckWithResult /
// Message.NackWithResult) when finished processing the Message. Calls to Ack or
// Nack have no effect after the first call.
//
// Message.Ack is fire-and-forget: it signals successful processing locally and
// discards server acknowledgment responses, so it cannot confirm settlement on
// subscriptions with exactly-once delivery enabled. Message.Nack indicates that
// the client will not or cannot process a Message and releases its lease
// immediately (setting the ack deadline to 0) for prompt redelivery. When
// processing fails transiently, handlers must explicitly call Message.Nack (or
// Message.NackWithResult); leaving a message unacknowledged causes automatic
// lease extension to hold it for up to ReceiveSettings.MaxExtension (60 minutes
// by default).
//
// If using exactly-once delivery, call Message.AckWithResult and
// Message.NackWithResult instead and await [AckResult.Get](ctx). Treat a
// message as settled only when Get returns [AcknowledgeStatusSuccess] and a nil
// error, confirming the server acknowledged it and it will not be redelivered.
// Permanent failures ([AcknowledgeStatusInvalidAckID] for expired or invalid ack
// IDs, [AcknowledgeStatusPermissionDenied], and
// [AcknowledgeStatusFailedPrecondition]) are not retried and return both the
// corresponding [AcknowledgeStatus] and a non-nil error.
type Message = ipubsub.Message

// msgAckHandler performs a safe cast of the message's ack handler to psAckHandler.
func msgAckHandler(m *Message, eod bool) (*psAckHandler, bool) {
	ackh, ok := ipubsub.MessageAckHandler(m).(*psAckHandler)
	ackh.exactlyOnceDelivery = eod
	return ackh, ok
}

func msgAckID(m *Message) string {
	if ackh, ok := msgAckHandler(m, false); ok {
		return ackh.ackID
	}
	return ""
}

// The done method of the iterator that created a Message.
type iterDoneFunc func(string, bool, *AckResult, time.Time)

func convertMessages(rms []*pb.ReceivedMessage, receiveTime time.Time, doneFunc iterDoneFunc) ([]*Message, error) {
	msgs := make([]*Message, 0, len(rms))
	for i, m := range rms {
		msg, err := toMessage(m, receiveTime, doneFunc)
		if err != nil {
			return nil, fmt.Errorf("pubsub: cannot decode the retrieved message at index: %d, message: %+v", i, m)
		}
		msgs = append(msgs, msg)
	}
	return msgs, nil
}

func toMessage(resp *pb.ReceivedMessage, receiveTime time.Time, doneFunc iterDoneFunc) (*Message, error) {
	ackh := &psAckHandler{ackID: resp.AckId}
	msg := ipubsub.NewMessage(ackh)
	if resp.Message == nil {
		return msg, nil
	}

	pubTime := resp.Message.PublishTime.AsTime()

	var deliveryAttempt *int
	if resp.DeliveryAttempt > 0 {
		da := int(resp.DeliveryAttempt)
		deliveryAttempt = &da
	}

	msg.Data = resp.Message.Data
	msg.Attributes = resp.Message.Attributes
	msg.ID = resp.Message.MessageId
	msg.PublishTime = pubTime
	msg.DeliveryAttempt = deliveryAttempt
	msg.OrderingKey = resp.Message.OrderingKey
	ackh.receiveTime = receiveTime
	ackh.doneFunc = doneFunc
	ackh.ackResult = ipubsub.NewAckResult()
	return msg, nil
}

// AckResult holds the asynchronous server result from a call to
// Message.AckWithResult or Message.NackWithResult.
//
// Call Get(ctx) to block until the server completes the acknowledgment/nack RPC
// or ctx is done, returning an [AcknowledgeStatus] and error:
//
//	// Get blocks until Ack/NackWithResult completes or ctx is done.
//	ackStatus, err := r.Get(ctx)
//	if err != nil || ackStatus != pubsub.AcknowledgeStatusSuccess {
//	    // Handle acknowledgment failure; message is not confirmed settled.
//	}
//
// On subscriptions with exactly-once delivery enabled, only
// [AcknowledgeStatusSuccess] with err == nil confirms settlement. Transient
// errors are retried internally by the client, whereas permanent failures
// ([AcknowledgeStatusInvalidAckID], [AcknowledgeStatusPermissionDenied], and
// [AcknowledgeStatusFailedPrecondition]) fail immediately without retrying.
// When exactly-once delivery is disabled on the subscription, AckResult
// resolves immediately with AcknowledgeStatusSuccess and nil error.
type AckResult = ipubsub.AckResult

// AcknowledgeStatus represents the server-confirmed outcome of an
// AckWithResult or NackWithResult request on an exactly-once delivery
// subscription.
type AcknowledgeStatus = ipubsub.AcknowledgeStatus

const (
	// AcknowledgeStatusSuccess indicates the server confirmed the ack or nack
	// request; for AckWithResult on an exactly-once delivery subscription, the
	// message is settled and will not be redelivered.
	AcknowledgeStatusSuccess AcknowledgeStatus = iota
	// AcknowledgeStatusPermissionDenied indicates a permanent, non-retryable
	// permission error (gRPC PERMISSION_DENIED) during acknowledgment.
	AcknowledgeStatusPermissionDenied
	// AcknowledgeStatusFailedPrecondition indicates a permanent, non-retryable
	// subscription state error (gRPC FAILED_PRECONDITION) during acknowledgment.
	AcknowledgeStatusFailedPrecondition
	// AcknowledgeStatusInvalidAckID indicates a permanent, non-retryable
	// failure because the message lease expired or the ack ID is invalid; the
	// message was not acknowledged and may be redelivered.
	AcknowledgeStatusInvalidAckID
	// AcknowledgeStatusOther indicates another error or context cancellation
	// prevented confirmation of the ack or nack request.
	AcknowledgeStatusOther
)

// psAckHandler handles ack/nack for the pubsub package.
type psAckHandler struct {
	// ackID is the identifier to acknowledge this message.
	ackID string

	// receiveTime is the time the message was received by the client.
	receiveTime time.Time

	calledDone bool

	// The done method of the iterator that created this Message.
	doneFunc iterDoneFunc

	// the ack result that will be returned for this ack handler
	// if AckWithResult or NackWithResult is called.
	ackResult *AckResult

	// exactlyOnceDelivery determines if the message needs to be delivered
	// exactly once.
	exactlyOnceDelivery bool
}

func (ah *psAckHandler) OnAck() {
	ah.done(true)
}

func (ah *psAckHandler) OnNack() {
	ah.done(false)
}

func (ah *psAckHandler) OnAckWithResult() *AckResult {
	// call done with true to indicate ack.
	ah.done(true)
	if !ah.exactlyOnceDelivery {
		return newSuccessAckResult()
	}
	return ah.ackResult
}

func (ah *psAckHandler) OnNackWithResult() *AckResult {
	// call done with false to indicate nack.
	ah.done(false)
	if !ah.exactlyOnceDelivery {
		return newSuccessAckResult()
	}
	return ah.ackResult
}

func (ah *psAckHandler) done(ack bool) {
	if ah.calledDone {
		return
	}
	ah.calledDone = true
	if ah.doneFunc != nil {
		ah.doneFunc(ah.ackID, ack, ah.ackResult, ah.receiveTime)
	}
}

// newSuccessAckResult returns an AckResult that resolves to success immediately.
func newSuccessAckResult() *AckResult {
	ar := ipubsub.NewAckResult()
	ipubsub.SetAckResult(ar, AcknowledgeStatusSuccess, nil)
	return ar
}
