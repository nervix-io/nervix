# The payments a deduplicator lets through from the accepted payments it is given as one slurped
# array: the first of every branch's payments with one sequence. A second one repeats a payment the
# deduplicator has seen. The moved-partition and interrupted-copy scenarios share it; the
# interrupted-copy one has no branches and names all its payments alike.
unique_by([.branch_name, .sequence])[]
