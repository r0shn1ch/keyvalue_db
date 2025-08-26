#include "../include/kv_store.hpp"
#include <iostream>
#include <thread>

int main() {
    vk::KVOptions opts;
    opts.wal_path = "vk_data.wal";
    opts.background_cleaner = true;
    opts.cleaner_interval_seconds = 1;

    vk::KVStore db(opts);

    std::cout << "Demo start\n";
    db.set("apple", "red", 0);
    db.set("banana", "yellow", 2);
    db.set("apricot", "orange", 5);
    db.set("avocado", "green", 3);
    std::cout << "size: " << db.size() << "\n";

    auto v = db.get("banana");
    std::cout << "banana = " << (v ? *v : "<none>") << "\n";

    auto range = db.getManySorted("a", 10);
    std::cout << "range from 'a':\n";
    for (auto &p : range) std::cout << p.first << " = " << p.second << "\n";

    std::cout << "Sleeping 2500 ms...\n";
    std::this_thread::sleep_for(std::chrono::milliseconds(2500));

    v = db.get("banana");
    std::cout << "banana after sleep = " << (v ? *v : "<expired>") << "\n";

    auto e = db.removeOneExpiredEntry();
    if (e) std::cout << "removed expired: " << e->first << " = " << e->second << "\n";

    std::cout << "Final content:\n";
    for (auto &p : db.getManySorted("", 100)) std::cout << p.first << " = " << p.second << "\n";

    db.flush();
    std::cout << "demo finished\n";
    return 0;
}
