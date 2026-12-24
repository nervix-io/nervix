# The two results the state-defaults graph owes one accepted reading: the reading with the profile that
# each junction's DEFAULT declares, since no profile ever arrives. One default writes numbers. The
# other leaves its number null, because its text is no number. A route writes 0 for a level or ratio
# its default omits, and -1 for a null unread.
. as $reading
| ({label: "numbers", level: 5, ratio: -0.5, unread: -1}, {label: "nothing", level: 0, ratio: 0, unread: -1})
| $reading + . + {event_id: "\($reading.event_id)-\(.label)"}
