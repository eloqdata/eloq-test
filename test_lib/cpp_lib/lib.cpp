// hash_wrapper.cpp
#include <string>
#include <functional>
#include <cstdlib>
extern "C"
{

    void seed_random(unsigned int seed)
    {
        srand(seed);
    }

    int generate_random()
    {
        return rand();
    }
    std::size_t hash_string(const char *str)
    {
        std::hash<std::string> hasher;
        return hasher(str);
    }
}
