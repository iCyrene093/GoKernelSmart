package net

import (
	"github.com/metacubex/mihomo/common/net/deadline"
	"github.com/metacubex/mihomo/common/net/packet"
)

type EnhancePacketConn = packet.EnhancePacketConn
type WaitReadFrom = packet.WaitReadFrom
type AnswerWatch = packet.AnswerWatch

var NewEnhancePacketConn = packet.NewEnhancePacketConn
var NewThreadSafePacketConn = packet.NewThreadSafePacketConn
var NewRefPacketConn = packet.NewRefPacketConn
var NewLenientPacketConn = packet.NewLenientPacketConn
var ReplaceLenient = packet.ReplaceLenient
var NewLenientConn = packet.NewLenientConn
var NewAnswerPacketConn = packet.NewAnswerPacketConn
var NewAnswerConn = packet.NewAnswerConn
var NewAnswerWatch = packet.NewAnswerWatch
var IsPacketLost = packet.IsPacketLost
var GrowSocketBuffers = packet.GrowSocketBuffers

var NewDeadlineNetPacketConn = deadline.NewNetPacketConn
var NewDeadlineEnhancePacketConn = deadline.NewEnhancePacketConn
var NewDeadlineSingPacketConn = deadline.NewSingPacketConn
var NewDeadlineEnhanceSingPacketConn = deadline.NewEnhanceSingPacketConn
