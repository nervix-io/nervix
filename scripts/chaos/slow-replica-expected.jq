# The one result the slow-replica graph owes an accepted record: the record with the number of rows
# its branch had let go when the guest let this one go. A guest that takes every row once, in
# order, counts each row's own place in its branch, which the generator wrote in branch_index.
. + {branch_count: .branch_index}
