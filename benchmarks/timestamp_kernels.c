#include <stddef.h>
#include <stdint.h>

void convert_offsets(const int64_t *timestamps, uint32_t *offsets, size_t count, int64_t base)
{
    for (size_t i = 0; i < count; ++i) {
        offsets[i] = (uint32_t)(timestamps[i] - base);
    }
}

uint64_t count64(const int64_t *timestamps, size_t count, int64_t lower, int64_t upper)
{
    uint64_t matches = 0;
    for (size_t i = 0; i < count; ++i) {
        matches += timestamps[i] >= lower && timestamps[i] < upper;
    }
    return matches;
}

uint64_t count32(const uint32_t *offsets, size_t count, uint32_t lower, uint32_t upper)
{
    uint64_t matches = 0;
    for (size_t i = 0; i < count; ++i) {
        matches += offsets[i] >= lower && offsets[i] < upper;
    }
    return matches;
}

uint64_t volume64(const int64_t *timestamps, const uint64_t *quantity, size_t count,
                  int64_t lower, int64_t upper)
{
    uint64_t volume = 0;
    for (size_t i = 0; i < count; ++i) {
        if (timestamps[i] >= lower && timestamps[i] < upper) {
            volume += quantity[i];
        }
    }
    return volume;
}

uint64_t volume32(const uint32_t *offsets, const uint64_t *quantity, size_t count,
                  uint32_t lower, uint32_t upper)
{
    uint64_t volume = 0;
    for (size_t i = 0; i < count; ++i) {
        if (offsets[i] >= lower && offsets[i] < upper) {
            volume += quantity[i];
        }
    }
    return volume;
}

typedef struct {
    int64_t open;
    int64_t high;
    int64_t low;
    int64_t close;
    uint64_t volume;
    uint64_t count;
} Candle;

static inline void add_trade(Candle *candle, int64_t price, uint64_t quantity)
{
    if (candle->count == 0) {
        candle->open = price;
        candle->high = price;
        candle->low = price;
    } else {
        if (price > candle->high) candle->high = price;
        if (price < candle->low) candle->low = price;
    }
    candle->close = price;
    candle->volume += quantity;
    candle->count++;
}

void candles64(const int64_t *timestamps, const int64_t *price, const uint64_t *quantity,
               size_t count, int64_t day_base, Candle *candles)
{
    for (size_t i = 0; i < count; ++i) {
        size_t second = (size_t)((timestamps[i] - day_base) / 1000000);
        add_trade(&candles[second], price[i], quantity[i]);
    }
}

void candles32(const uint32_t *offsets, const int64_t *price, const uint64_t *quantity,
               size_t count, size_t base_second, Candle *candles)
{
    for (size_t i = 0; i < count; ++i) {
        size_t second = base_second + offsets[i] / 1000000U;
        add_trade(&candles[second], price[i], quantity[i]);
    }
}
