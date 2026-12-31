---
name: connect-a-game
description: Connect a Go game to ShardPilot and check it. Use it for analytics, a new event and before a release.
---

# Connect a game to ShardPilot: Go

You are done when step 6 leaves nothing.

## 1. Look, then ask once

Find levels, matches or runs, the tutorial, screens, features, coins, lives, ads, purchases,
accounts: where each begins, ends or changes, and what already sends events.

Then ask in **one** message:

- **Consent.** Where does the game record the player's answer? If it asks nothing, stop and propose a
  question for the game: before the first event, two equal buttons, Yes and No, changeable later.
  An example, the studio decides about its own words: "May we record how you play and when the game crashes, such as levels, scores and time, and your device type, under a random ID, to improve the game?"
  With these words the crash reports of the game wait for the yes too. Or leave "and when the game
  crashes" out, and the studio's own notice says that they are sent.

- **The check.** They add the MCP server `https://app.shardpilot.com/api/analytics/v1/mcp` and sign in. A running
  session may not see its tools.
- Missing addresses and keys.

## 2. Start the SDK

Follow its README (https://github.com/shardpilot/shardpilot-go).

- **Consent.** Send for a player only when the game has recorded a yes: on a server the SDK does not
  wait for an answer.
- **Crash reports.** The game reports its own. Those of a server go through `pkg/crash`.

## 3. Send what every game sends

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

- A progression is a level, match, run or quest, not a spin or a hit. Back at its start is a new one.
- First its type: `a` to `z` and `_`, no digit. Then its name in the game's content, never translated.
- Finish it on every way out: won, lost, left. "Ended" is for a run that nobody can win. When
  the game closes inside one, send nothing.
- Keep the object: it measures the time.
- Every game has screens: the title, the game, the result.
- Send a tutorial step when the player has done it.
- With a server: each type from one side only, purchases from the server. Without one the person
  connects the store.
- Call each where it happens, not every frame. Every earn and spend is one event, sent at once.

**Never send one of these under your own name** (`level_started`): replace it.

## 4. Add the game's own events

Only what step 3 misses, in small letters. What varies is a property: `boss_met` with `boss`, never
`boss_dragon_met`. A new name waits in the Console under **Events → New**.

## 5. Keep out of every event

Names, e-mail addresses, phone numbers, messages and any typed text, the exact place, passwords,
keys and tokens. No property begins with `sp_`. A server token never goes into the game.

## 6. Try it and check it

Run the server with a test player who said yes. Do everything once: win a match, lose one, leave one, earn and spend, make a test purchase. Log what each call returns: the check sees names, not results. Stop the server with `gp.Close(ctx)`, give `ctx` a deadline and log the error: without one, all that was accepted has gone out.

Then check, and name in `none` what the game does not have (`progressions`, `tutorial`,
`features`, `resources`, `ads`, `purchases`, `accounts`):

`is_it_connected({"game":"tiles","environment":"develop","none":"purchases,accounts"})`

`tiles` is your app key. Without the tool the person calls it, or reads you **Settings → SDK**.
Refused: repair the field, keep the name. No end or start: one way through the game does not call it.

Screens, features, the tutorial and ads come from the SDK in the game. If they are missing, tell the person, and do not send them from the server.

## 7. Describe it

For ShardPilot's own AI; keep what is right.

`describe_game({"game":"tiles","says":"Match tiles. A move is one swap."})`
`describe_events({"game":"tiles","events":[{"event":"boss_met","says":"The player meets a boss."}]})`

## 8. Report

What arrives, what is missing and why, what you did not test: release build, phone.
