//! Subtracting one from a stable order ID gives a slot and generation. A long-lived
//! order may span multiple turns of the slot table, so retain simultaneous
//! generations in an overflow map rather than evicting a live order.
use std::collections::HashMap;

const CAPACITY: usize = 256;

#[derive(Clone, Copy)]
struct Key {
    slot: usize,
    generation: usize,
}

impl Key {
    #[inline]
    fn from_index(index: usize) -> Self {
        Self {
            slot: index % CAPACITY,
            generation: index / CAPACITY,
        }
    }
}

struct Entry<T> {
    generation: usize,
    value: T,
}

pub(crate) struct ActiveSlots<T> {
    slots: Box<[Option<Entry<T>>]>,
    overflow: HashMap<usize, T>,
}

impl<T> ActiveSlots<T> {
    pub fn new() -> Self {
        Self {
            slots: (0..CAPACITY).map(|_| None).collect(),
            overflow: HashMap::new(),
        }
    }

    #[inline]
    pub fn get(&self, index: usize) -> Option<&T> {
        let key = Key::from_index(index);
        if let Some(entry) = &self.slots[key.slot] {
            if entry.generation == key.generation {
                return Some(&entry.value);
            }
        }
        self.overflow.get(&index)
    }

    #[inline]
    pub fn set(&mut self, index: usize, value: T) {
        let key = Key::from_index(index);
        let slot = &mut self.slots[key.slot];
        match slot {
            Some(entry) if entry.generation == key.generation => entry.value = value,
            Some(_) => {
                self.overflow.insert(index, value);
            }
            None => {
                // A previously displaced order may be updated after the primary
                // occupant retired. Never leave a second copy behind.
                if !self.overflow.is_empty() {
                    self.overflow.remove(&index);
                }
                *slot = Some(Entry {
                    generation: key.generation,
                    value,
                });
            }
        }
    }

    #[inline]
    pub fn remove(&mut self, index: usize) -> Option<T> {
        let key = Key::from_index(index);
        let slot = &mut self.slots[key.slot];
        if slot
            .as_ref()
            .is_some_and(|entry| entry.generation == key.generation)
        {
            return slot.take().map(|entry| entry.value);
        }
        self.overflow.remove(&index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn simultaneous_generations_and_stale_removal() {
        let mut slots = ActiveSlots::new();
        for i in 0..4 {
            slots.set(i * CAPACITY, i);
        }
        assert_eq!(slots.remove(0), Some(0));
        slots.set(CAPACITY, 11);
        assert_eq!(slots.get(0), None);
        assert_eq!(slots.remove(0), None);
        assert_eq!(slots.remove(CAPACITY), Some(11));
        assert_eq!(slots.get(CAPACITY), None);
        slots.set(4 * CAPACITY, 4);
        assert_eq!(slots.remove(CAPACITY), None);
        for i in 2..=4 {
            assert_eq!(slots.remove(i * CAPACITY), Some(i));
        }
        assert!(slots.overflow.is_empty());
    }
}
