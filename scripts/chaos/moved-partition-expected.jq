# The payments the moved-partition scenario's deduplicator lets through from the accepted payments
# it is given as one slurped array: the first of every customer's payments with one sequence. A
# second one repeats a payment its customer's branch has seen.
unique_by([.branch_name, .sequence])[]
