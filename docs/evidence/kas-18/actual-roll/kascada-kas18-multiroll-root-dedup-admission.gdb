set pagination off
set breakpoint pending on
set environment KASCADA_TEST_DRIVER polling
break /home/jason/repos/kascada/src/resources.rs:225
commands
silent
set language c
if (*(unsigned long long*)counter > limit - amount)
printf "ACTUAL REFUSAL used=%llu amount=%llu limit=%llu\n", *(unsigned long long*)counter, amount, limit
bt 20
disable 1
end
set language auto
continue
end
run --exact storage::append::roll_tests::real_roll_preserves_committed_source_and_checkpoint_across_three_segments --nocapture --test-threads=1
