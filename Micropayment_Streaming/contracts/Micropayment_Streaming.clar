;; Micropayment Streaming Protocol
;; Enable real-time payment streaming for salaries, subscriptions, and vesting schedules

;; Constants
(define-constant contract-owner tx-sender)
(define-constant err-owner-only (err u200))
(define-constant err-not-found (err u201))
(define-constant err-already-exists (err u202))
(define-constant err-unauthorized (err u203))
(define-constant err-insufficient-balance (err u204))
(define-constant err-invalid-amount (err u205))
(define-constant err-invalid-duration (err u206))
(define-constant err-stream-not-active (err u207))
(define-constant err-stream-ended (err u208))
(define-constant err-nothing-to-withdraw (err u209))
(define-constant err-invalid-recipient (err u210))
(define-constant err-already-cancelled (err u211))
(define-constant err-stream-active (err u212))

;; Stream status enum
(define-constant status-active u1)
(define-constant status-paused u2)
(define-constant status-cancelled u3)
(define-constant status-completed u4)

;; Data Variables
(define-data-var stream-counter uint u0)
(define-data-var total-streaming-volume uint u0)
(define-data-var platform-fee-bps uint u10) ;; 0.1% = 10 basis points
(define-data-var min-stream-duration uint u144) ;; ~1 day in blocks
(define-data-var max-streams-per-user uint u50)

;; Data Maps

;; Main stream data
(define-map streams
    { stream-id: uint }
    {
        sender: principal,
        recipient: principal,
        total-amount: uint,
        amount-per-block: uint,
        start-time: uint,
        end-time: uint,
        last-withdrawal-time: uint,
        withdrawn-amount: uint,
        status: uint,
        stream-type: (string-ascii 20), ;; "salary", "subscription", "vesting"
        created-at: uint,
        cancelled-at: uint
    }
)

;; Track user's streams
(define-map sender-streams
    { sender: principal }
    { stream-ids: (list 50 uint), count: uint }
)

(define-map recipient-streams
    { recipient: principal }
    { stream-ids: (list 50 uint), count: uint }
)

;; Stream metadata for additional info
(define-map stream-metadata
    { stream-id: uint }
    {
        title: (string-utf8 100),
        description: (string-utf8 500),
        tags: (list 5 (string-ascii 20))
    }
)

;; Track total balance locked in contract per user
(define-map user-locked-balance
    { user: principal }
    { balance: uint }
)

;; Withdrawal history for analytics
(define-map withdrawal-history
    { stream-id: uint, withdrawal-count: uint }
    {
        amount: uint,
        timestamp: uint,
        recipient: principal
    }
)

(define-map stream-withdrawal-count
    { stream-id: uint }
    { count: uint }
)

;; Read-only functions

(define-read-only (get-stream (stream-id uint))
    (map-get? streams { stream-id: stream-id })
)

(define-read-only (get-stream-metadata (stream-id uint))
    (map-get? stream-metadata { stream-id: stream-id })
)

(define-read-only (get-sender-streams (sender principal))
    (default-to 
        { stream-ids: (list), count: u0 }
        (map-get? sender-streams { sender: sender })
    )
)

(define-read-only (get-recipient-streams (recipient principal))
    (default-to 
        { stream-ids: (list), count: u0 }
        (map-get? recipient-streams { recipient: recipient })
    )
)

(define-read-only (get-user-locked-balance (user principal))
    (default-to u0 
        (get balance (map-get? user-locked-balance { user: user }))
    )
)

(define-read-only (get-current-time)
    ;; Using burn-block-height as time proxy
    burn-block-height
)

;; Calculate withdrawable amount at current time
(define-read-only (get-withdrawable-amount (stream-id uint))
    (match (get-stream stream-id)
        stream
        (let
            (
                (current-time (get-current-time))
                (time-elapsed (if (> current-time (get last-withdrawal-time stream))
                                  (- current-time (get last-withdrawal-time stream))
                                  u0))
                (earned-amount (* time-elapsed (get amount-per-block stream)))
                (max-withdrawable (- (get total-amount stream) (get withdrawn-amount stream)))
            )
            (if (is-eq (get status stream) status-active)
                (if (>= current-time (get end-time stream))
                    (ok max-withdrawable)
                    (ok (if (< earned-amount max-withdrawable) earned-amount max-withdrawable))
                )
                (ok u0)
            )
        )
        (err err-not-found)
    )
)

;; Calculate total streamed so far
(define-read-only (get-total-streamed (stream-id uint))
    (match (get-stream stream-id)
        stream
        (let
            (
                (current-time (get-current-time))
                (time-since-start (if (>= current-time (get start-time stream))
                                     (- current-time (get start-time stream))
                                     u0))
                (total-earned (* time-since-start (get amount-per-block stream)))
                (max-amount (get total-amount stream))
            )
            (ok (if (< total-earned max-amount) total-earned max-amount))
        )
        (err err-not-found)
    )
)

;; Get streaming rate per second (for display purposes)
(define-read-only (get-stream-rate (stream-id uint))
    (match (get-stream stream-id)
        stream (ok (get amount-per-block stream))
        (err err-not-found)
    )
)

;; Check if stream is active
(define-read-only (is-stream-active (stream-id uint))
    (match (get-stream stream-id)
        stream 
        (and 
            (is-eq (get status stream) status-active)
            (< (get-current-time) (get end-time stream))
        )
        false
    )
)

;; Private functions

(define-private (add-to-sender-streams (sender principal) (stream-id uint))
    (let
        (
            (current-data (get-sender-streams sender))
            (current-ids (get stream-ids current-data))
            (current-count (get count current-data))
        )
        (map-set sender-streams
            { sender: sender }
            {
                stream-ids: (unwrap-panic (as-max-len? (append current-ids stream-id) u50)),
                count: (+ current-count u1)
            }
        )
    )
)

(define-private (add-to-recipient-streams (recipient principal) (stream-id uint))
    (let
        (
            (current-data (get-recipient-streams recipient))
            (current-ids (get stream-ids current-data))
            (current-count (get count current-data))
        )
        (map-set recipient-streams
            { recipient: recipient }
            {
                stream-ids: (unwrap-panic (as-max-len? (append current-ids stream-id) u50)),
                count: (+ current-count u1)
            }
        )
    )
)

(define-private (update-locked-balance (user principal) (amount uint) (is-add bool))
    (let
        (
            (current-balance (get-user-locked-balance user))
        )
        (map-set user-locked-balance
            { user: user }
            { balance: (if is-add 
                          (+ current-balance amount)
                          (- current-balance amount))
            }
        )
    )
)

(define-private (record-withdrawal (stream-id uint) (amount uint) (recipient principal))
    (let
        (
            (current-count (default-to u0 
                (get count (map-get? stream-withdrawal-count { stream-id: stream-id }))
            ))
            (new-count (+ current-count u1))
        )
        (map-set withdrawal-history
            { stream-id: stream-id, withdrawal-count: new-count }
            {
                amount: amount,
                timestamp: (get-current-time),
                recipient: recipient
            }
        )
        (map-set stream-withdrawal-count
            { stream-id: stream-id }
            { count: new-count }
        )
    )
)

;; Public functions

;; Create a new payment stream
(define-public (create-stream
    (recipient principal)
    (total-amount uint)
    (duration uint)
    (stream-type (string-ascii 20))
    (title (string-utf8 100))
    (description (string-utf8 500)))
    (let
        (
            (stream-id (+ (var-get stream-counter) u1))
            (current-time (get-current-time))
            (end-time (+ current-time duration))
            (amount-per-block (/ total-amount duration))
            (sender-stream-count (get count (get-sender-streams tx-sender)))
        )
        ;; Validations
        (asserts! (not (is-eq recipient tx-sender)) err-invalid-recipient)
        (asserts! (> total-amount u0) err-invalid-amount)
        (asserts! (>= duration (var-get min-stream-duration)) err-invalid-duration)
        (asserts! (< sender-stream-count (var-get max-streams-per-user)) err-owner-only)
        (asserts! (> amount-per-block u0) err-invalid-amount)
        
        ;; Transfer total amount to contract
        (try! (stx-transfer? total-amount tx-sender (as-contract tx-sender)))
        
        ;; Create stream
        (map-set streams
            { stream-id: stream-id }
            {
                sender: tx-sender,
                recipient: recipient,
                total-amount: total-amount,
                amount-per-block: amount-per-block,
                start-time: current-time,
                end-time: end-time,
                last-withdrawal-time: current-time,
                withdrawn-amount: u0,
                status: status-active,
                stream-type: stream-type,
                created-at: current-time,
                cancelled-at: u0
            }
        )
        
        ;; Store metadata
        (map-set stream-metadata
            { stream-id: stream-id }
            {
                title: title,
                description: description,
                tags: (list stream-type)
            }
        )
        
        ;; Update tracking
        (add-to-sender-streams tx-sender stream-id)
        (add-to-recipient-streams recipient stream-id)
        (update-locked-balance tx-sender total-amount true)
        
        ;; Update counters
        (var-set stream-counter stream-id)
        (var-set total-streaming-volume (+ (var-get total-streaming-volume) total-amount))
        
        (ok stream-id)
    )
)

;; Withdraw available funds from stream
(define-public (withdraw-from-stream (stream-id uint))
    (let
        (
            (stream (unwrap! (get-stream stream-id) err-not-found))
            (withdrawable (unwrap! (get-withdrawable-amount stream-id) err-not-found))
            (current-time (get-current-time))
        )
        ;; Validations
        (asserts! (is-eq tx-sender (get recipient stream)) err-unauthorized)
        (asserts! (is-eq (get status stream) status-active) err-stream-not-active)
        (asserts! (> withdrawable u0) err-nothing-to-withdraw)
        
        ;; Update stream
        (map-set streams
            { stream-id: stream-id }
            (merge stream {
                withdrawn-amount: (+ (get withdrawn-amount stream) withdrawable),
                last-withdrawal-time: current-time,
                status: (if (>= (+ (get withdrawn-amount stream) withdrawable) (get total-amount stream))
                           status-completed
                           status-active)
            })
        )
        
        ;; Record withdrawal
        (record-withdrawal stream-id withdrawable tx-sender)
        
        ;; Transfer funds
        (try! (as-contract (stx-transfer? withdrawable tx-sender (get recipient stream))))
        
        ;; Update sender's locked balance
        (update-locked-balance (get sender stream) withdrawable false)
        
        (ok withdrawable)
    )
)

;; Cancel stream and refund remaining balance
(define-public (cancel-stream (stream-id uint))
    (let
        (
            (stream (unwrap! (get-stream stream-id) err-not-found))
            (current-time (get-current-time))
            (withdrawable (unwrap! (get-withdrawable-amount stream-id) err-not-found))
            (remaining-balance (- (get total-amount stream) (get withdrawn-amount stream) withdrawable))
        )
        ;; Only sender can cancel
        (asserts! (is-eq tx-sender (get sender stream)) err-unauthorized)
        (asserts! (is-eq (get status stream) status-active) err-already-cancelled)
        
        ;; If there's withdrawable amount, send it to recipient first
        (if (> withdrawable u0)
            (begin
                (try! (as-contract (stx-transfer? withdrawable tx-sender (get recipient stream))))
                (record-withdrawal stream-id withdrawable (get recipient stream))
            )
            true
        )
        
        ;; Refund remaining balance to sender
        (if (> remaining-balance u0)
            (try! (as-contract (stx-transfer? remaining-balance tx-sender (get sender stream))))
            true
        )
        
        ;; Update stream status
        (map-set streams
            { stream-id: stream-id }
            (merge stream {
                status: status-cancelled,
                cancelled-at: current-time,
                withdrawn-amount: (+ (get withdrawn-amount stream) withdrawable)
            })
        )
        
        ;; Update locked balance
        (update-locked-balance (get sender stream) (+ withdrawable remaining-balance) false)
        
        (ok true)
    )
)

;; Pause a stream
(define-public (pause-stream (stream-id uint))
    (let
        (
            (stream (unwrap! (get-stream stream-id) err-not-found))
        )
        (asserts! (is-eq tx-sender (get sender stream)) err-unauthorized)
        (asserts! (is-eq (get status stream) status-active) err-stream-not-active)
        
        (map-set streams
            { stream-id: stream-id }
            (merge stream { status: status-paused })
        )
        
        (ok true)
    )
)

;; Resume a paused stream
(define-public (resume-stream (stream-id uint))
    (let
        (
            (stream (unwrap! (get-stream stream-id) err-not-found))
            (current-time (get-current-time))
        )
        (asserts! (is-eq tx-sender (get sender stream)) err-unauthorized)
        (asserts! (is-eq (get status stream) status-paused) err-stream-active)
        (asserts! (< current-time (get end-time stream)) err-stream-ended)
        
        (map-set streams
            { stream-id: stream-id }
            (merge stream { 
                status: status-active,
                last-withdrawal-time: current-time
            })
        )
        
        (ok true)
    )
)

;; Batch create multiple streams (for payroll)
(define-public (batch-create-streams
    (recipients (list 20 principal))
    (amounts (list 20 uint))
    (duration uint)
    (stream-type (string-ascii 20)))
    (let
        (
            (results (map create-single-stream-helper 
                         recipients 
                         amounts))
        )
        (ok results)
    )
)

(define-private (create-single-stream-helper (recipient principal) (amount uint))
    (create-stream 
        recipient 
        amount 
        u4320 ;; Default 30 days
        "salary"
        u"Salary Payment"
        u"Monthly salary stream"
    )
)

;; Admin functions

(define-public (set-platform-fee (new-fee uint))
    (begin
        (asserts! (is-eq tx-sender contract-owner) err-owner-only)
        (asserts! (<= new-fee u100) err-invalid-amount) ;; Max 1%
        (var-set platform-fee-bps new-fee)
        (ok true)
    )
)

(define-public (set-min-stream-duration (new-duration uint))
    (begin
        (asserts! (is-eq tx-sender contract-owner) err-owner-only)
        (var-set min-stream-duration new-duration)
        (ok true)
    )
)

(define-public (set-max-streams-per-user (new-max uint))
    (begin
        (asserts! (is-eq tx-sender contract-owner) err-owner-only)
        (asserts! (<= new-max u100) err-invalid-amount)
        (var-set max-streams-per-user new-max)
        (ok true)
    )
)

;; Get contract stats
(define-read-only (get-contract-stats)
    (ok {
        total-streams: (var-get stream-counter),
        total-volume: (var-get total-streaming-volume),
        platform-fee: (var-get platform-fee-bps),
        min-duration: (var-get min-stream-duration)
    })
)

;; Initialize
(begin
    (var-set stream-counter u0)
    (var-set total-streaming-volume u0)
)