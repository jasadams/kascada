set pagination off
set breakpoint pending on
set environment KASCADA_TEST_DRIVER polling
break /tmp/kascada-kas18-inventory/src/resources.rs:225
commands
silent
set language c
if (*(unsigned long long*)counter > limit - amount)
printf "ACTUAL REFUSAL used=%llu amount=%llu limit=%llu\n", *(unsigned long long*)counter, amount, limit
bt 20
end
set language auto
continue
end
break /tmp/kascada-kas18-inventory/src/io.rs:362
commands
silent
printf "IO SLOT SEARCH\n"
bt 6
continue
end
run --exact storage::append::tests::two_partition_owners_share_fifo_io_without_bypassing_an_older_ready_group --nocapture --test-threads=1
