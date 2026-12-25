package waportal

import "wa-rtc-bridge/pkg/portal"

// ExampleConfig is the calls block of the network section, which the fork appends to
// mautrix-whatsapp's example config: the upgrader (portal.UpgradeConfig) keeps only the
// keys present there. A Go constant, not a .yaml file: mautrix-whatsapp's .gitignore
// ignores *.yaml.
const ExampleConfig = `
# Bridge 1:1 WhatsApp voice and video calls to Element Call (MatrixRTC) in DM portals. Needs unencrypted portals,
# Synapse with MSC4140 (max_event_delay_duration) and MSC4143 rtc/transports, and a LiveKit + lk-jwt focus.
# false = upstream behaviour: no call handling on the WhatsApp connection, no power-level changes.
calls:
    enabled: false
` + portal.ExampleRingRecipient + `    # When your connection is lost during a call, the call is held until you are back, at most until 30 s after Matrix
    # noticed (about 45 s after the loss). true = from 2 s after the loss the contact gets no audio and video, their
    # phone shows "Reconnecting" and hangs up by itself about 33 s after the loss; false = they hear silence.
    hold_pause_media: true
    # WhatsApp group calls from group portals: "!wa call" in a group portal rings you, and your answer calls the
    # group on WhatsApp as a voice call. Not in group portals shared with another Matrix user's login or with a relay.
    group_calls:
        # The Matrix users whose logins may call their groups, e.g. ["@you:example.com"]. Empty = nobody: group
        # portals stay as they are. A group portal's first call allows call memberships and call declines there
        # for good (its power levels), which enables Element's call buttons in it.
        users: []
        # false = only groups with one other member, called 1:1. true = groups with up to 31 other members too:
        # every member's phone rings.
        multi: false
`
