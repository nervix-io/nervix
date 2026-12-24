# Reading number $sequence of the customers of SOURCE in the traded-keys scenario, one for each customer:
# of all customers, or only of the early or the late ones.
#
# A key lies in partition `seed mod n` of n partitions. The digits below are the seeds modulo 12 of the
# customers SOURCE-1, SOURCE-2 and so on, each as one digit of base 12. Of every remainder the first
# sixteen customers take part, four of them early and twelve late. So the keys of one source take every
# way a key can take between four and six partitions, sixteen keys for each remainder: 64 stay,
# partitions 0 and 2 take 16 over from each other, partitions 1 and 3 do the same, and 64 lie in a
# partition that only the larger count has.
#
# $partitions is the count in force when the reading is sent, and placed_in the partition its key lies
# in under that count.
def remainder: if . >= 97 then . - 87 else . - 48 end;
{ack: ("9a22a696953bab5888954442ba953353ba7a24128b012513705a90217513524a656a04b4518"
       + "1a4a4a5b925a4a25009084656903766796877967a535a65b33a85442b170b3b6888a64377b7"
       + "75392b0a958369205b52ba58501701623399a896656783a07ba586280781a848a4866313bb8"
       + "537380a6247394b121a9472095573265b4a9a6b238957a1341"),
 no_ack: ("91157b3b48297184a939b523b9960463369515520828638b10aa70239431b451a8a24b00241"
          + "9b29670a31936828448a98313104bb3a1250809230987907a68b07110a512a6144717480186"
          + "90b8bb543757890a057948b70198814502401b6b253579b88614137007b020b98a797b14448"
          + "5114120b1649217931084259881946b5876a321584985172272a2a34908742b2b135116006")}[$source]
| explode
| to_entries
| map({number: (.key + 1), key: (.value | remainder)})
| group_by(.key)
| map(.[:16]
      | if $customers == "early" then .[:4]
        elif $customers == "late" then .[4:]
        elif $customers == "all" then .
        else error("no customers are called \($customers)") end)
| flatten
| sort_by(.number)[]
| {event_id: "\($run_id)-traded-\($source)-\(.number)-\($sequence)",
   branch_name: "\($source)-\(.number)", sequence: $sequence,
   content: "reading \($sequence) of \($source) customer \(.number)",
   placed_in: (.key % $partitions)}
