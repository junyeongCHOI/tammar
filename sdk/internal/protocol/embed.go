// Package protocol embeds the Valkey queue scripts.
package protocol

import _ "embed"

//go:embed events.lua
var events string

//go:embed legacy.lua
var legacy string

//go:embed sharded.lua
var sharded string

//go:embed sharded-legacy.lua
var shardedLegacy string

//go:embed membership.lua
var membership string

//go:embed planner.lua
var planner string

//go:embed offer.lua
var offer string

//go:embed turn.lua
var turn string

//go:embed fanout.lua
var fanout string

func Events() string        { return events }
func Legacy() string        { return legacy }
func Sharded() string       { return sharded }
func ShardedLegacy() string { return shardedLegacy }
func Membership() string    { return membership }
func Planner() string       { return planner }
func Offer() string         { return offer }
func Turn() string          { return turn }
func Fanout() string        { return fanout }
