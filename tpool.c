#include "tpool.h"

#include <stdlib.h>

enum job_kind { JOB_SOUP, JOB_NOODLE, JOB_TOPPING };

struct order_item {
    Order *order;
    struct order_item *next;
};

struct bowl_state {
    Noodle noodle;
    Topping topping;
    unsigned char have_noodle;
    unsigned char have_topping;
    unsigned char claimed;
    pthread_mutex_t bowl_mutex;
};

struct order_state {
    Order *order;
    Soup soup;
    int have_soup;
    int remaining_jobs;
    struct bowl_state *bowls;
    pthread_mutex_t order_mutex;
};

struct job {
    enum job_kind kind;
    int bowl_id;
    struct order_state *state;
    struct job *next;
};

struct tpool {
    pthread_t frontend;
    pthread_t workers[32];
    int num_threads;

    pthread_mutex_t order_mutex;
    pthread_mutex_t job_mutex;
    pthread_mutex_t pool_mutex;
    pthread_cond_t order_ready;
    pthread_cond_t job_ready;
    pthread_cond_t all_served;
    struct order_item *orders_head;
    struct order_item *orders_tail;
    struct job *jobs_head;
    struct job *jobs_tail;
    size_t pending_orders;
    int order_stopping;
    int job_stopping;
};

static void enqueue_job(struct tpool *pool, struct job *job)
{
    pthread_mutex_lock(&pool->job_mutex);
    job->next = NULL;
    if (pool->jobs_tail)
        pool->jobs_tail->next = job;
    else
        pool->jobs_head = job;
    pool->jobs_tail = job;
    pthread_cond_broadcast(&pool->job_ready);
    pthread_mutex_unlock(&pool->job_mutex);
}

static void *frontend_main(void *arg)
{
    struct tpool *pool = arg;

    for (;;) {
        pthread_mutex_lock(&pool->order_mutex);
        while (pool->orders_head == NULL && !pool->order_stopping)
            pthread_cond_wait(&pool->order_ready, &pool->order_mutex);
        if (pool->orders_head == NULL && pool->order_stopping) {
            pthread_mutex_unlock(&pool->order_mutex);
            return NULL;
        }
        struct order_item *item = pool->orders_head;
        pool->orders_head = item->next;
        if (pool->orders_head == NULL)
            pool->orders_tail = NULL;
        pthread_mutex_unlock(&pool->order_mutex);

        Order *order = item->order;
        free(item);
        struct order_state *state = malloc(sizeof(*state));
        state->order = order;
        state->soup = 0;
        state->have_soup = 0;
        state->remaining_jobs = 2 * order->num_bowls + 1;
        state->bowls = calloc((size_t)order->num_bowls, sizeof(*state->bowls));
        pthread_mutex_init(&state->order_mutex, NULL);

        struct job *soup = malloc(sizeof(*soup));
        soup->kind = JOB_SOUP;
        soup->bowl_id = -1;
        soup->state = state;
        enqueue_job(pool, soup);

        for (int i = 0; i < order->num_bowls; ++i) {
            pthread_mutex_init(&state->bowls[i].bowl_mutex, NULL);
            struct job *noodle = malloc(sizeof(*noodle));
            noodle->kind = JOB_NOODLE;
            noodle->bowl_id = i;
            noodle->state = state;
            enqueue_job(pool, noodle);

            struct job *topping = malloc(sizeof(*topping));
            topping->kind = JOB_TOPPING;
            topping->bowl_id = i;
            topping->state = state;
            enqueue_job(pool, topping);
        }
    }
}

static void serve_ready_bowl(struct order_state *state,
                             int bowl_id)
{
    struct bowl_state *bowl = &state->bowls[bowl_id];
    int serve_it = 0;
    int have_soup = 0;
    Noodle noodle = 0;
    Topping topping = 0;
    Soup soup = 0;
    
    pthread_mutex_lock(&state->order_mutex);
    if (state->have_soup) {
      soup =  state->soup;
      have_soup = 1;
    }
    pthread_mutex_unlock(&state->order_mutex);

    pthread_mutex_lock(&state->bowls[bowl_id].bowl_mutex);
    if (have_soup && bowl->have_noodle && bowl->have_topping &&
        !bowl->claimed) {
        bowl->claimed = 1;
        noodle = bowl->noodle;
        topping = bowl->topping;
        serve_it = 1;
    }
    pthread_mutex_unlock(&state->bowls[bowl_id].bowl_mutex);

    if (!serve_it)
        return;

    serve(state->order, bowl_id, noodle, soup, topping);

}

static void *worker_main(void *arg)
{
    struct tpool *pool = arg;

    for (;;) {
        pthread_mutex_lock(&pool->job_mutex);
        while (pool->jobs_head == NULL && !pool->job_stopping)
            pthread_cond_wait(&pool->job_ready, &pool->job_mutex);
        if (pool->jobs_head == NULL && pool->job_stopping) {
            pthread_mutex_unlock(&pool->job_mutex);
            return NULL;
        }
        struct job *job = pool->jobs_head;
        pool->jobs_head = job->next;
        if (pool->jobs_head == NULL)
            pool->jobs_tail = NULL;
        pthread_mutex_unlock(&pool->job_mutex);

        struct order_state *state = job->state;
        struct bowl_state *working_bowl = &state->bowls[job->bowl_id];
        switch (job->kind) {
        case JOB_SOUP:
            Soup soup = brew_soup(state->order);
            pthread_mutex_lock(&state->order_mutex);
            state->soup = soup;
            state->have_soup = 1;
            pthread_mutex_unlock(&state->order_mutex);
            int num_bowls = state->order->num_bowls;
            for (int i = 0; i < num_bowls; ++i)
                serve_ready_bowl(state, i);
            break;
        case JOB_NOODLE:
            Noodle noodle = cook_noodle(state->order, job->bowl_id);
            pthread_mutex_lock(&working_bowl->bowl_mutex);
            working_bowl->noodle = noodle;
            working_bowl->have_noodle = 1;
            pthread_mutex_unlock(&working_bowl->bowl_mutex);
            serve_ready_bowl(state, job->bowl_id);
            break;
        case JOB_TOPPING:
            Topping topping = cut_topping(state->order, job->bowl_id);
            pthread_mutex_lock(&working_bowl->bowl_mutex);
            working_bowl->topping = topping;
            working_bowl->have_topping = 1;
            pthread_mutex_unlock(&working_bowl->bowl_mutex);
            serve_ready_bowl(state, job->bowl_id);
            break;
        default:
            break;
        }
        free(job);

        pthread_mutex_lock(&state->order_mutex);
        --state->remaining_jobs;
        int free_state = state->remaining_jobs == 0;
        pthread_mutex_unlock(&state->order_mutex);

        if (free_state) {
            pthread_mutex_lock(&pool->pool_mutex);
            --pool->pending_orders;
            pthread_cond_broadcast(&pool->all_served);
            pthread_mutex_unlock(&pool->pool_mutex);
            pthread_mutex_destroy(&state->order_mutex);
            for (int i=0; i < state->order->num_bowls; ++i)
              pthread_mutex_destroy(&state->bowls[i].bowl_mutex);
            free(state->bowls);
            free(state);
        }
    }
}

struct tpool *tpool_init(int num_threads)
{
    struct tpool *pool = calloc(1, sizeof(*pool));
    if (!pool)
        return NULL;
    pool->num_threads = num_threads;
    pthread_mutex_init(&pool->order_mutex, NULL);
    pthread_mutex_init(&pool->job_mutex, NULL);
    pthread_mutex_init(&pool->pool_mutex, NULL);
    pthread_cond_init(&pool->order_ready, NULL);
    pthread_cond_init(&pool->job_ready, NULL);
    pthread_cond_init(&pool->all_served, NULL);

    if (pthread_create(&pool->frontend, NULL, frontend_main, pool) != 0)
        abort();
    for (int i = 0; i < num_threads; ++i) {
        if (pthread_create(&pool->workers[i], NULL, worker_main, pool) != 0)
            abort();
    }
    return pool;
}

void tpool_order(struct tpool *pool, Order *order)
{
    struct order_item *item = malloc(sizeof(*item));
    item->order = order;
    item->next = NULL;
    pthread_mutex_lock(&pool->pool_mutex);
    ++pool->pending_orders;
    pthread_mutex_unlock(&pool->pool_mutex);

    pthread_mutex_lock(&pool->order_mutex);
    if (pool->orders_tail)
        pool->orders_tail->next = item;
    else
        pool->orders_head = item;
    pool->orders_tail = item;
    pthread_cond_signal(&pool->order_ready);
    pthread_mutex_unlock(&pool->order_mutex);
}

void tpool_synchronize(struct tpool *pool)
{
    pthread_mutex_lock(&pool->pool_mutex);
    while (pool->pending_orders != 0)
        pthread_cond_wait(&pool->all_served, &pool->pool_mutex);
    pthread_mutex_unlock(&pool->pool_mutex);
}

void tpool_destroy(struct tpool *pool)
{
    pthread_mutex_lock(&pool->order_mutex);
    pool->order_stopping = 1;
    pthread_cond_broadcast(&pool->order_ready);
    pthread_mutex_unlock(&pool->order_mutex);

    pthread_join(pool->frontend, NULL);

    pthread_mutex_lock(&pool->job_mutex);
    pool->job_stopping = 1;
    pthread_cond_broadcast(&pool->job_ready);
    pthread_mutex_unlock(&pool->job_mutex);
    for (int i = 0; i < pool->num_threads; ++i)
        pthread_join(pool->workers[i], NULL);

    pthread_cond_destroy(&pool->all_served);
    pthread_cond_destroy(&pool->job_ready);
    pthread_cond_destroy(&pool->order_ready);
    pthread_mutex_destroy(&pool->pool_mutex);
    pthread_mutex_destroy(&pool->job_mutex);
    pthread_mutex_destroy(&pool->order_mutex);
    free(pool);
}
