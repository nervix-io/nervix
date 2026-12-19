# The records the returning-branch scenario sends in step $step, in order. Each names its branch,
# its kind, the lifetime of its branch it belongs to, its sequence within its branch and its value.
# A reading is a row for the window. A touch keeps its branch active and gives the window no row.
# acme's first lifetime ends when gamma takes its place, and acme returns as its second lifetime.
# Which branch is the less recently active decides which one a new key replaces, so every step that
# changes that order is a step of its own.
{
  acme: [["acme", "reading", 1, 1, 1]],
  beta: [["beta", "reading", 1, 1, 10]],
  gamma: [["gamma", "reading", 1, 1, 100]],
  touch: [["beta", "touch", 1, 2, 0]],
  return: [["acme", "reading", 2, 2, 2]],
  completion: [["acme", "reading", 2, 3, 3], ["beta", "reading", 1, 3, 20],
               ["acme", "reading", 2, 4, 4], ["beta", "reading", 1, 4, 30],
               ["acme", "reading", 2, 5, 5]]
}[$step][]
| {event_id: "\($run_id)-returning-\(.[0])-\(.[3])", branch_name: .[0], kind: .[1],
   lifetime: .[2], sequence: .[3], value: .[4]}
