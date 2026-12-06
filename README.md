# nhl-goals

Predicts how many goals will be scored in an NHL game and compares that to the sportsbook's over/under line.

## The big picture

```
   Every shot from past games            Tonight's matchup
   (where, what kind, what situation)    (teams, starting goalies, schedule)
               │                                     │
               ▼                                     │
   1. How dangerous was each shot?                   │
               │                                     │
               ▼                                     │
   2. How good is each team at creating              │
      and preventing chances?  ◄─────────────────────┤
               │                                     │
   3. How good is each goalie,  ◄────────────────────┘
      given the shots they actually faced?
               │
               ▼
   4. Expected goals for each team tonight
               │
               ▼
   5. Play the game out 20,000 times, including
      score effects, pulled goalies, empty nets and overtime
               │
               ▼
   6. Chance the game goes over or under the line,
      compared with the sportsbook's price
```

## 1. Shot quality

Not all shots are equal. A wrister from the blue line through traffic rarely goes in. A one-timer from the slot on a cross-ice pass often does. The model looks at every unblocked shot from the past season and learns how likely each kind is to become a goal, based on:

- **Distance and angle** to the net. Shots from in tight and in front are far more dangerous than shots from the boards or bad angles.
- **Shot type**: wrist shot, slapshot, snapshot, backhand, tip-in, deflection, wraparound.
- **Rebounds**: a second shot moments after the first, while the goalie is out of position.
- **Rush chances**: shots right after the puck comes up the ice, before the defense is set.
- **Manpower**: power play, penalty kill, or even strength.

Each shot gets an "expected goals" value, or xG: a shot that goes in 1 time in 10 is worth 0.1 xG.

## 2. Team ratings

Goals are noisy: a team can outplay its opponent and lose 4–1 to a hot goalie. So teams are rated mainly on **the quality of chances they create and allow**, not on the goals that happened to go in. For each team the model estimates:

- **Offense**: how much xG they generate.
- **Defense**: how much xG they give up.
- **Home ice**: teams score a little more at home.
- **Back-to-backs**: a team playing its second game in two nights scores about 8% less.

Recent games count more than old ones: a game from four months ago counts about half as much as last night's. Early in the season, or for a team with few games played, ratings are pulled toward league average so a hot or cold first week doesn't fool the model.

## 3. Goalies

A goalie behind a great defense faces easy shots, so a good save percentage can flatter them. The model instead compares **goals allowed to expected goals allowed**: did the goalie stop more or fewer pucks than an average goalie would have on the same shots? That's "goals saved above expected."

Goalies are rated slowly and conservatively, because goaltending is famously streaky. A backup with 10 starts is assumed to be roughly average-or-slightly-worse until they prove otherwise.

**Who starts matters a lot.** The app pulls projected and confirmed starters from DailyFaceoff, and you can override them. About half of the model's edge comes from knowing who's in net before the betting line fully reacts.

## 4. Tonight's expected goals

The model puts it together for tonight's game: home team offense vs. away team defense, the starting goalie each team will face, home ice, and whether either team is on a back-to-back. That gives an expected goal rate for each side.

## 5. Playing the game out

A total isn't just the sum of two averages. How a game unfolds changes how many goals get scored, so the model simulates the game 20,000 times, ten seconds at a time:

- **Period effects**: scoring rates differ by period. The third period plays differently from the first.
- **Score effects**: a team that's trailing pushes and outshoots its opponent, while the leader sits back. Trailing teams score more often, and they also give up more chances against.
- **Pulled goalies**: when a team trails by 1, 2 or 3 late, the model uses how often coaches pull the goalie at each point of the last six minutes. Once the net is empty:
  - the trailing team gets **6-on-5** scoring chances, and
  - the leading team gets **empty-net** chances.

  Together these late goals add about half a goal per game on average, and they're a big reason close games go over.
- **Overtime and shootouts**: a game tied after regulation adds exactly one goal to the total, whether it's decided in overtime or a shootout. A game tied 3–3 after 60 minutes counts as 7 goals.

These patterns are all learned from actual NHL play-by-play, not assumed.

## 6. Comparing with the sportsbook

The 20,000 simulated games give a full spread of outcomes: how often the game finishes with 4 goals, 5, 6, 7 and so on. From that the model gets the chance of going over or under the line, and compares it to the odds the book is offering. A bet is flagged only when the model's edge is at least 4% after accounting for the book's cut.

## How good is it?

Tested on about 680 games the model had never seen:

- **Against the closing line** (the final odds right before puck drop): no edge. By game time, the market has usually priced in everything the model knows.
- **Against the opening line**: real but modest. Lines tended to move toward the model's view before puck drop, and its flagged bets made money at opening prices. The sample is small, though, and the true edge could be anywhere from zero to well above that.

**Practical takeaway:** picks are worth taking early, ideally soon after starting goalies are projected or confirmed and before the line moves. If the line has already moved to the model's number, the edge is gone. The Slate tab shows each game's opening and current line so you can see this.

## Where the data comes from

- **NHL** play-by-play: every shot, goal, goalie and situation
- **DailyFaceoff**: projected and confirmed starting goalies
- **ESPN / DraftKings**: over/under lines and odds, current and historical
