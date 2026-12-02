#!lua
-- One trusted entry point. All reads and planning precede the sole write.
-- KEYS: ordered bucket keys. ARGV: operation, bounds, six strings per bucket.
local M = 4503599627370495
local function dec(n) return string.format("%.0f", n) end
local function number(s)
    if type(s) ~= "string" or #s > 16 or not string.match(s, "^%d+$")
        or (#s > 1 and string.sub(s, 1, 1) == "0") then return nil end
    local n = tonumber(s)
    -- The grammar above admits only canonical unsigned decimal integers.
    -- Every value through M is represented exactly by binary64. A decimal
    -- formatting round trip for every journal field is therefore redundant.
    if not n or n < 0 or n > M then return nil end
    return n
end
local function floorDiv(a, b)
    local q = math.floor(a / b)
    local product = q * b
    if product > a then return q - 1 end
    if a - product >= b then return q + 1 end
    return q
end
local function ceilDiv(a, b)
    local q = floorDiv(a, b)
    return q + (a - q * b == 0 and 0 or 1)
end
-- Integer remainder through the same corrected division helper. All
-- operands are within M; the product of the quotient and divisor is exact.
local function remainder(a, b)
    return a-floorDiv(a,b)*b
end
local function gcd(a, b)
    while b~=0 do
        a,b=b,remainder(a,b)
    end
    return a
end
local function err(code) return {"error", code} end
local function positive(n) return n and n > 0 end
local function fingerprint(s)
    return type(s) == "string" and #s == 64 and string.match(s, "^[0-9a-f]+$")
end
local function policy(a, f, c, p, q)
    if not fingerprint(f) or not positive(c) or not positive(p) or q == nil then return nil end
    local h
    if a == "fixed" or a == "log" then
        if q ~= 0 then return nil end
        h = p
    elseif a == "counter" then
        if q ~= 0 or p > floorDiv(M, 2) or c > floorDiv(M, p) then return nil end
        h = 2 * p
    elseif a == "token" or a == "gcra" then
        if not positive(q) or c > floorDiv(M, q) then return nil end
        h = ceilDiv(c * q, p)
    else return nil end
    return {a=a, f=f, c=c, p=p, q=q, h=h}
end
local function sameParameters(a,b)
    return a.a == b.a and a.c == b.c and a.p == b.p and a.q == b.q
end
local function samePolicy(a,b)
    return a.f == b.f and sameParameters(a,b)
end
local op = ARGV[1]
local maxLog, maxRecord, maxBatch, maxHorizon, maxBatchLog = number(ARGV[2]), number(ARGV[3]), number(ARGV[4]), number(ARGV[5]), number(ARGV[6])
if not positive(maxLog) or maxLog > 8192 or not positive(maxRecord) or maxRecord < 512 or maxRecord > 1048576
    or not positive(maxBatch) or maxBatch < maxRecord or maxBatch > 4194304 or not positive(maxHorizon)
    or not positive(maxBatchLog) or maxBatchLog < maxLog or maxBatchLog > 8192
    or #KEYS < 1 or #KEYS > 128 or #ARGV ~= 6 + 6 * #KEYS
    or (op ~= "consume" and op ~= "inspect" and op ~= "reset")
    or (op ~= "consume" and #KEYS ~= 1) then return err("unsupported") end

-- Check capability on the executing node before any quota decision, including
-- normal denials. Explicit script flags forbid read-only replicas.
if redis.REDIS_VERSION_NUM < 0x070000 or (#KEYS > 1 and redis.REDIS_VERSION_NUM < 0x080400) then
    return err("unsupported")
end

-- TIME is the first Redis command and cannot debit quota. Use pcall so
-- an ACL or server rejection is a known no-commit failure, not an
-- unclassified top-level Lua error at the transport boundary.
local time = redis.pcall("TIME")
if type(time)~="table" or time.err or #time~=2 then return err("backend") end
local seconds, micros = number(time[1]), tonumber(time[2])
if seconds == nil or not micros or micros < 0 or micros >= 1000000
    or seconds > floorDiv(M, 1000) then return err("clock") end
local now = seconds * 1000 + math.floor(micros / 1000)
if now > M then return err("clock") end

local function bounded(p)
    return p.h <= maxHorizon and (p.a ~= "log" or math.min(p.c,p.p) <= maxLog)
end

-- Parse the fixed-size header before the payload. Enforce the remaining
-- aggregate entry budget while iterating, not after decoding a whole journal.
-- A malformed unexamined suffix cannot be certified when the work budget
-- is exhausted; return capacity instead of risking unbounded validation.
local function decode(raw, logBudget, requested, cost, prepareDebit)
    local wire=raw.."|"
    local p,last,expiry,firstOffset,fields
    local header=requested.header
    -- Exact equality includes the version, fingerprint, all canonical
    -- parameters and the final delimiter. These bytes were already
    -- validated in the request; this is not a fingerprint-only shortcut.
    if header and string.sub(raw,1,#header)==header then
        p=requested
        local _,stop,lastField,expiryField=string.find(wire,"^([^|]*)|([^|]*)|",#header+1)
        if not stop then return nil, "state" end
        last,expiry=number(lastField),number(expiryField)
        firstOffset=stop+1
    else
        -- A historical or damaged identity must still pass the original
        -- complete header checks, even when it is logically expired.
        fields=string.gmatch(wire,"([^|]*)|")
        local v={}
        firstOffset=1
        for i=1,8 do
            local field=fields()
            if not field or field=="" or #field>64 then return nil, "state" end
            v[i]=field
            firstOffset=firstOffset+#field+1
        end
        if v[1]~="1" then return nil, "state" end
        p=policy(v[2],v[3],number(v[4]),number(v[5]),number(v[6]))
        last,expiry=number(v[7]),number(v[8])
    end
    if not p or last == nil or not expiry or last > M-p.h or expiry <= last or expiry > last+p.h then
        return nil, "state"
    end
    -- Admission bounds apply to the requested policy, not the identity
    -- of a historical record. A valid expired record is logically absent
    -- even if its old policy exceeds the current configuration.
    local s = {p=p,last=last,expiry=expiry}
    local c, w = p.c, p.p
    if p.a == "log" then
        -- Unit and full-capacity charges need only the first or last live
        -- deadline. Retain a numeric prefix index only for intermediate
        -- weighted charges against a compatible, active journal.
        local retain=op=="consume" and now<expiry and samePolicy(p,requested)
        -- Near-full charges can use the small complementary tail instead
        -- of an almost complete numeric prefix index.
        local reverseRetry=retain and cost>=256 and cost<c and c-cost<=32
        local entries=retain and cost>1 and cost<c and not reverseRetry and {} or nil
        local indexing=entries
        local indexLimit=cost
        local sum,prev=0,-1
        local count,expired,expiredCount,lastCostBytes=0,0,0,0
        local firstLive,lastCost
        local intrinsicLimit=math.min(c,w)
        local cutoff=now-w
        -- Keep the byte offset of the first surviving pair. The header
        -- and each pair have canonical pipe delimiters; all bytes are
        -- still validated before a surviving suffix can be reused.
        local cursor=firstOffset
        while cursor<=#wire do
            if count>=intrinsicLimit then return nil, "state" end
            -- Existing journals may have been written with a higher
            -- per-policy admission limit. Count every physical pair,
            -- including the expired prefix and logically expired state.
            if count>=logBudget then return nil, "capacity" end
            -- One anchored match validates both decimal fields and their
            -- delimiters. Never search ahead past malformed bytes. Check
            -- the budget before examining even a truncated final pair.
            local _,stop,timestamp,cost=string.find(wire,"^(%d+)|(%d+)|",cursor)
            if not stop or #timestamp>16 or #cost>16
                or (#timestamp>1 and string.byte(timestamp)==48)
                or (#cost>1 and string.byte(cost)==48) then return nil, "state" end
            local t=tonumber(timestamp)
            local k=#cost==1 and string.byte(cost)-48 or tonumber(cost)
            -- last and c-sum are already <= M; these bounds reject any
            -- larger numbers, including an out-of-range 16-digit field.
            if t == nil or t <= prev or t > last or last-t >= w or not positive(k) or k > c-sum then
                return nil, "state"
            end
            cursor=stop+1
            count=count+1
            sum,prev=sum+k,t
            if t<=cutoff then
                expired=expired+k
                expiredCount=expiredCount+1
                firstOffset=cursor
            else
                if firstLive==nil then firstLive=t end
                if indexing then
                    local prefix=sum-expired
                    indexing[#indexing+1]=t
                    indexing[#indexing+1]=prefix
                    -- The eventual deficit is at most the requested cost:
                    -- used <= capacity, so no later prefix can be needed.
                    -- Stop indexing, not validating the physical journal.
                    if prefix>=indexLimit then indexing=nil end
                end
            end
            lastCost=k
            lastCostBytes=#cost
        end
        if prev ~= last or expiry ~= last+w then return nil, "state" end
        s.logCount=count
        s.logRemaining=c-(sum-expired)
        -- Keep the original validated bytes for accepted writes. No
        -- per-entry arrays are needed for unit/full charges, inspection,
        -- reset, incompatible policies or expired records.
        if retain then
            s.entries=entries
            s.liveCount=count-expiredCount
            s.firstLive=firstLive
            s.reverseRetry=reverseRetry
            if prepareDebit or reverseRetry then s.raw=raw end
            if prepareDebit then
                s.firstOffset=firstOffset
                s.lastCost=lastCost
                s.lastCostBytes=lastCostBytes
            end
        end
    else
        fields=fields or string.gmatch(string.sub(wire,firstOffset),"([^|]*)|")
        local a=number(fields())
        if p.a == "fixed" then
            local start,used=a,number(fields())
            if start == nil or start > last or not positive(used) or used > c or start+w ~= expiry
                or (start<last and used<2) then
                return nil, "state"
            end
            s.start,s.used=start,used
        elseif p.a == "counter" then
            local prev,cur=a,number(fields())
            local b=w-(last-floorDiv(last,w)*w)
            -- Time is nonnegative. Before the first aligned window has
            -- ended, there cannot have been any previous-window debits.
            if prev == nil or not positive(cur) or prev > c or cur > c
                or (prev>0 and last<w)
                or prev*b > (c-cur)*w or expiry ~= last+b+w then return nil, "state" end
            s.prev,s.cur=prev,cur
        else
            local debt=a
            -- Only accepted, positive-cost operations persist a new debt.
            -- Every persisted value therefore covers at least one full
            -- debit. Refills subtract integer multiples of the rate, and
            -- saturation at zero preserves the common divisor invariant.
            if not debt or debt < p.q or debt > c*p.q or expiry ~= last+ceilDiv(debt,w) then return nil, "state" end
            -- Integral debts can be produced by a fresh integer debit.
            -- Nonintegral debts require a positive residual after a refill.
            local residue=remainder(debt,p.q)
            if residue~=0 then
                local capacity=c*p.q
                if w>=capacity then return nil, "state" end
                local residual=capacity-w
                if residual<p.q then
                    -- High-rate regime: one tick leaves less than a full
                    -- debit; two ticks clear any debt (a nonintegral debt
                    -- implies c>=2). The first positive residual is
                    -- capacity-rate, from a full debt. Subsequent refills
                    -- either clear the debt or subtract period-residual
                    -- from its residue, after charging c-1 whole units.
                    -- Same-tick debits preserve the residue. Thus every
                    -- positive residue belongs to this descending sequence.
                    local step=p.q-residual
                    if residue>residual or remainder(residual-residue,step)~=0 then return nil, "state" end
                elseif remainder(debt,gcd(w,p.q))~=0 then
                    return nil, "state"
                end
            end
            -- Both continuous algorithms use equivalent debt internally, but
            -- policy identities remain distinct.
            s.debt=debt
        end
        if fields()~=nil then return nil, "state" end
    end
    return s
end

local function encode(p, payload, expiry)
    -- Plans only reference validated request policies. Reuse their exact
    -- canonical header instead of formatting those integers again.
    local prefix=p.header..dec(now).."|"..dec(expiry)
    if type(payload)=="string" then
        return prefix.."|"..payload
    end
    local fields={prefix}
    for _,v in ipairs(payload) do
        fields[#fields+1]=type(v)=="string" and v or dec(v)
    end
    return table.concat(fields,"|")
end

-- Return the number of physically decoded entries even when the record is
-- logically expired: CPU work has already been spent reading that journal.
local function read(key, budget, logBudget, requested, cost, prepareDebit)
    local n=redis.pcall("STRLEN",key)
    if type(n)=="table" and n.err then
        return nil,0,0,string.sub(n.err,1,9)=="WRONGTYPE" and "state" or "backend"
    end
    -- A record larger than the format's hard operational ceiling could
    -- never have been written by this implementation. A smaller record
    -- exceeding only the reader's configured budget might be valid old
    -- state. Do not label its unexamined contents as corrupt.
    if n > 1048576 then return nil,0,0,"state" end
    if n > maxRecord or n > budget then return nil,0,0,"capacity" end
    local raw=redis.pcall("GET",key)
    if type(raw)=="table" and raw.err then return nil,0,0,"backend" end
    if raw == false then return nil,0,0,nil end
    if type(raw)~="string" or #raw~=n then return nil,0,0,"state" end
    local s,e=decode(raw,logBudget,requested,cost,prepareDebit)
    if not s then return nil,0,0,e end
    local count=s.logCount or 0
    local ttl=redis.pcall("PEXPIRETIME",key)
    if type(ttl)=="table" and ttl.err then return nil,0,0,"backend" end
    if type(ttl)~="number" or ttl<s.expiry or ttl>M then return nil,0,0,"state" end
    if now < s.last then return nil,0,0,"clock" end
    if now >= s.expiry then return nil,n,count,nil end
    return s,n,count,nil
end

-- Only called on a denied near-full charge after complete validation.
-- At the earliest eligible instant the remaining live suffix weighs at
-- most capacity-cost. Walking back from the newest entry, the first pair
-- whose inclusion exceeds that threshold is exactly the required expiry.
local function suffixRetry(raw,threshold,w)
    -- Positive weights bound the search to threshold+1 pairs, each at most
    -- 34 bytes including both delimiters (16 decimal digits per field).
    local reversed=string.reverse(string.sub(raw,-34*(threshold+1)))
    local cursor,sum=1,0
    for _=1,threshold+1 do
        local _,stop,weight,timestamp=string.find(reversed,"^(%d+)|(%d+)|",cursor)
        if not stop then error("Inconsistent validated log suffix") end
        sum=sum+tonumber(string.reverse(weight))
        if sum>threshold then
            return tonumber(string.reverse(timestamp))+w-now
        end
        cursor=stop+1
    end
    error("Inconsistent validated log weight")
end

-- Return unchanged snapshot, retry delay and a planned post-acceptance
-- snapshot/payload. Planning does not mutate Redis or the unchanged snapshot.
local function plan(p,s,k,prepareDebit)
    local c,w=p.c,p.p
    local rem,reset,retry,after,afterReset,payload
    if p.a=="fixed" then
        local start,used=now,0
        if s then start,used=s.start,s.used end
        rem=c-used
        reset=used==0 and 0 or start+w-now
        if op=="inspect" then return {rem=rem,reset=reset} end
        if k<=rem then
            if prepareDebit then
                after,afterReset,payload=rem-k,start+w-now,{start,used+k}
            end
            retry=0
        else retry=reset end
    elseif p.a=="log" then
        rem=s and s.logRemaining or c
        reset=s and s.expiry-now or 0
        if op=="inspect" then return {rem=rem,reset=reset} end
        if k<=rem then
            -- Materialize the accepted payload only after every member
            -- accepts and the aggregate output entry budget is checked.
            retry=0
            if prepareDebit then
                after,afterReset=rem-k,w
                local merged=s and s.last==now
                local count=(s and s.liveCount or 0)+(merged and 0 or 1)
                -- A retry index has no purpose in an accepted write plan.
                if s then s.entries=nil end
                payload={state=s,cost=k,count=count,merged=merged}
            end
        elseif k==c then
            -- The full capacity is available only after the final live pair.
            retry=reset
        else
            local needed=k-rem
            if needed==1 then
                -- A positive entry always covers a one-unit deficit.
                retry=s.firstLive+w-now
            elseif s.reverseRetry then
                retry=suffixRetry(s.raw,c-k,w)
            else
                -- The active cumulative weights are strictly increasing.
                -- Locate the first prefix covering the deficit exactly.
                local entries=s.entries
                local lo,hi=1,#entries/2
                while lo<hi do
                    local mid=math.floor((lo+hi)/2)
                    if entries[2*mid]<needed then lo=mid+1
                    else hi=mid end
                end
                retry=entries[2*lo-1]+w-now
            end
        end
    elseif p.a=="counter" then
        local b,prev,cur=0,0,0
        if s then
            -- The decoder validates the end of the following aligned
            -- window, and read() passes only logically active records.
            -- More than one window left means the current count is still
            -- in its original window. At equality it becomes previous.
            reset=s.expiry-now
            if reset>w then prev,cur,b=s.prev,s.cur,reset-w
            else prev,b=s.cur,reset end
        else
            b=w-(now-floorDiv(now,w)*w)
            reset=0
        end
        local free=(c-cur)*w-prev*b
        rem=floorDiv(free,w)
        if op=="inspect" then return {rem=rem,reset=reset} end
        if k<=rem then
            -- floor((free-k*w)/w) = floor(free/w)-k.
            if prepareDebit then
                after,afterReset,payload=rem-k,b+w,{prev,cur+k}
            end
            retry=0
        else
            local deficit=k*w-free
            if deficit<=prev*b then retry=ceilDiv(deficit,prev)
            else retry=b+ceilDiv(deficit-prev*b,cur) end
        end
    else
        local capacity=c*p.q
        local debt=0
        reset=0
        if s then
            -- read() guarantees last <= now < expiry, and decode() proves
            -- expiry=last+ceil(debt/rate). Thus elapsed*rate < stored debt
            -- <= M, so the product is exact and cannot overshoot recovery.
            local elapsed=now-s.last
            debt=s.debt-elapsed*w
            reset=s.expiry-now
        end
        local free=capacity-debt
        rem=floorDiv(free,p.q)
        if op=="inspect" then return {rem=rem,reset=reset} end
        local cost=k*p.q
        if k<=rem then
            if prepareDebit then
                local newDebt=debt+cost
                after,afterReset,payload=rem-k,ceilDiv(newDebt,w),{newDebt}
            end
            retry=0
        else retry=ceilDiv(cost-free,w) end
    end
    return {rem=rem,reset=reset,retry=retry,after=after,afterReset=afterReset,payload=payload,p=p}
end

local requests, seen = {}, {}
-- Validate every requested policy before reading any state.
for i,key in ipairs(KEYS) do
    if seen[key] then return err("unsupported") end
    seen[key]=true
    local j=7+(i-1)*6
    local p=policy(ARGV[j],ARGV[j+1],number(ARGV[j+2]),number(ARGV[j+3]),number(ARGV[j+4]))
    local k=number(ARGV[j+5])
    if not p or not positive(k) or k>p.c or not bounded(p) then return err("unsupported") end
    if now>M-p.h then return err("clock") end
    p.header=table.concat({"1",ARGV[j],ARGV[j+1],ARGV[j+2],ARGV[j+3],ARGV[j+4]},"|").."|"
    requests[i]={p=p,k=k}
end

local function acceptedLogPayload(plan)
    local log=plan.payload
    local s,k=log.state,log.cost
    if not s then return dec(now).."|"..dec(k) end
    -- The complete record has already passed canonical validation.
    -- Copy only its surviving suffix and format the new/changed pair.
    if log.merged then
        return string.sub(s.raw,s.firstOffset,#s.raw-s.lastCostBytes)..dec(s.lastCost+k)
    end
    return string.sub(s.raw,s.firstOffset).."|"..dec(now).."|"..dec(k)
end

local plans,totalRead,totalLogRead,maxRetry = {},0,0,0
for i,key in ipairs(KEYS) do
    local p,k=requests[i].p,requests[i].k
    local prepareDebit=maxRetry==0 and op=="consume"
    local s,n,count,e=read(key,maxBatch-totalRead,maxBatchLog-totalLogRead,p,k,prepareDebit)
    if e then return err(e) end
    totalRead=totalRead+n
    totalLogRead=totalLogRead+count
    if s and not samePolicy(s.p,p) then
        -- Format v1 and the core v1 policies have deterministic identities.
        -- Equal fingerprints with different parameters, or equal parameters
        -- with different fingerprints, cannot describe two valid v1 policies.
        -- Both-different identities may still represent a genuine policy change.
        if s.p.f==p.f or sameParameters(s.p,p) then return err("state") end
        return err("mismatch")
    end
    if op=="reset" then
        if not s then return {"ok"} end
        local result=redis.pcall("DEL",key)
        if type(result)=="table" and result.err then return err("backend") end
        -- A single-key DEL can only acknowledge zero or one removal.
        -- Zero still satisfies the reset postcondition: the key is absent.
        if result~=0 and result~=1 then return err("indeterminate") end
        return {"ok"}
    end
    local next=plan(p,s,k,prepareDebit)
    if op=="inspect" then return {"ok",dec(next.rem),dec(next.reset)} end
    -- A denial makes every debit plan disposable, not the remaining input
    -- validations. Keep earlier snapshots but release their payload refs.
    if maxRetry==0 and next.retry>0 then
        for _,previous in ipairs(plans) do
            previous.payload=nil
            previous.after=nil
            previous.afterReset=nil
        end
    end
    plans[i]=next
    maxRetry=math.max(maxRetry,next.retry)
end

local accepted=maxRetry==0
-- Count planned output entries before materializing any accepted journals.
-- A normal quota denial has no output state and needs no write budget.
if accepted then
    local totalLogWrite=0
    for _,p in ipairs(plans) do
        if p.p.a=="log" then
            local count=p.payload.count
            if count>maxLog or count>maxBatchLog-totalLogWrite then return err("capacity") end
            totalLogWrite=totalLogWrite+count
        end
    end
end
local response={"ok",accepted and "1" or "0",dec(maxRetry)}
local writes,totalWrite,latest = {},0,0
for i,p in ipairs(plans) do
    if accepted then
        local expiry=now+p.afterReset
        local payload=p.p.a=="log" and acceptedLogPayload(p) or p.payload
        local encoded=encode(p.p,payload,expiry)
        if #encoded>maxRecord or #encoded>maxBatch-totalWrite then return err("capacity") end
        totalWrite=totalWrite+#encoded
        latest=math.max(latest,expiry)
        writes[#writes+1]=KEYS[i]; writes[#writes+1]=encoded
        response[#response+1]=dec(p.after); response[#response+1]=dec(p.afterReset)
    else
        response[#response+1]=dec(p.rem); response[#response+1]=dec(p.reset)
    end
end
if not accepted then return response end

-- One final mutating command; never simulate rollback. Shared physical expiry
-- is no earlier than each individual logical deadline in the encoded record.
local result
if #KEYS==1 then
    result=redis.pcall("SET",writes[1],writes[2],"PXAT",dec(latest))
else
    local args={dec(#KEYS)}
    for _,v in ipairs(writes) do args[#args+1]=v end
    args[#args+1]="PXAT"; args[#args+1]=dec(latest)
    result=redis.pcall("MSETEX",unpack(args))
end
if type(result)=="table" and result.err then
    if string.sub(result.err,1,3)=="OOM" then return err("capacity") end
    return err("backend")
end
if (#KEYS==1 and (type(result)~="table" or result.ok~="OK")) or (#KEYS>1 and result~=1) then
    -- Unknown result cannot be certified as a no-commit error.
    return err("indeterminate")
end
return response
