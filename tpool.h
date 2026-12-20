#ifndef HW4_TPOOL_H
#define HW4_TPOOL_H

#include <pthread.h>
#include "kitchen.h"

struct tpool;

struct tpool *tpool_init(int num_threads);
void tpool_order(struct tpool *pool, Order *order);
void tpool_synchronize(struct tpool *pool);
void tpool_destroy(struct tpool *pool);

#endif /* HW4_TPOOL_H */
