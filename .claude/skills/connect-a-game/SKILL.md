---
name: connect-a-game
description: Connect a Go game to ShardPilot and check that it is right. Use it when a game gets analytics, before you send or name an event, and before a release.
---

# Connect a game to ShardPilot: Go

You are done when the check in step 6 leaves nothing to do.

## 1. Look at the game first

Write down what it has: levels, matches or runs; a tutorial; screens; features such as a daily
bonus; coins, energy or lives; ads; purchases; accounts. For each, find where it begins, ends or
changes. Search for calls that send events already.

Ask the person only what the code cannot tell: the SDK's addresses and keys, an analytics read key
for step 6, and whether the game has a server.

## 2. Start the SDK

Follow the README of the SDK (https://github.com/shardpilot/shardpilot-go). Send your tests to the Development environment.

The game reports its crashes itself. Those of a server go through `pkg/crash`.

**Leave consent and age alone.** The game's question, its words, moment and default stay as they
are. Send for a player only when the game has recorded a yes: on a server the SDK does not wait for an answer.

## 3. Send what every game sends

For these things use these calls, and no other:

```go
// Progressions
// One handle for each player of the match.
gp := gameplay.New(client)
match := gp.StartProgression(playerID, "match", "", nil)
// ... the player plays ...
_ = match.Finish(gameplay.ResultSuccess, nil) // or ResultFailure, ResultDraw, ResultAbandoned, ResultEnded

// Resources
_ = gp.Earn(playerID, "coins", 50, "level_reward", nil)
_ = gp.Spend(playerID, "coins", 30, "booster", nil)

// Purchases
_ = client.EnqueuePurchase(shardpilot.Purchase{
	EventID:       purchaseID, // a UUID, the same one at every attempt
	TransactionID: receipt.TransactionID,
	UserID:        playerID,
	Product:       "gem_pack_small",
	Amount:        4.99,
	Currency:      "USD",
})

// Accounts
_ = client.Enqueue(shardpilot.Event{Name: "account_created", UserID: account.ID})

// Your own events
_ = client.Enqueue(shardpilot.Event{Name: "boss_met", UserID: playerID, Props: map[string]any{"boss": "dragon"}})
```

- A progression is a level, a match, a run, a quest: from about ten seconds on. A spin or a hit is
  none.
- Its first word is the type: `a` to `z` and `_`, no digit. The second is its name in the game's
  content, the same in every language.
- Finish it on every way out: won, lost, left. "Ended" is for a run that nobody can win. A game
  that closes inside one sends no end.
- Keep the object while it runs. The SDK measures the time.
- Send a step of the tutorial when the player has done it.
- Either the game or its server reports a type, never both.
- Only a server sends a purchase. Without one, leave it out and tell the person to connect the
  store.
- Call each one once, where the thing happens: not in an update loop, nor in both the interface and
  the logic.

**Never send one of these things under a name of your own**, such as `level_started` or
`coins_spent`. Replace one that you find.

## 4. Add the game's own events

Only for a question that the calls above do not answer. Say what happened in small letters:
`boss_met`. What varies is a property: `boss_met` with `boss`, never `boss_dragon_met`. Send a
number as a number.

Tell the person each new name and what it is for. It waits in the Console under **Events → New**.

## 5. Keep out of every event

Names, e-mail addresses, phone numbers, messages and any typed text, the exact place, passwords,
keys and tokens. No property begins with `sp_`. A server token never goes into the game.

## 6. Check it

Run a development build and answer the question with yes. Do everything once: win a level, lose
one, leave one, finish the tutorial, open the screens, earn and spend, watch an ad, cause the test
report of step 2. Log what each call returns: the check sees names, not results. Close the game the
normal way and start it again for half a minute: what was left goes out then.

Now ask, and name in `none` what the game does not have (`progressions`, `tutorial`, `features`,
`resources`, `ads`, `purchases`, `accounts`):

- Command line, with an analytics read key in `SHARDPILOT_ANALYTICS_KEY`:
  `shardpilot check --workspace <key> --app <key> --environment <key> --none purchases,accounts`
- ShardPilot MCP server: the tool `get_game_standard`.
- Neither: the person reads you the list under **Settings → SDK**.

It says:

- **missing**: name it in `none`, or find out why. The call is not reached, or it returns a refusal,
  or the log of the SDK names one.
- **refused because of a field**: repair the field and keep the name of the event.
- **an end, a start or a step has not arrived**: one way through the game does not call it.
- **looks like this**: if it is the same thing, replace your own name with the call of step 3.

Repeat until it leaves nothing to do.

## 7. Say what you did

Name what arrives, what the game does not have, your own events with their reasons, and what you did
not test: a release build, a real ad, a phone. Claim only what you have seen arrive.
