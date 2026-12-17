export const publicationChecks = String.raw`
-- Read-only probes catch key-type and ACL failures before publishing a record.
local function keyError(command,key)
    local result=redis.pcall(command,key)
    if type(result)=='table' then return result end
end
local function counterValue(value)
    -- Leave headroom for a whole batch and preserve exact Lua arithmetic.
    return not value or (value=='0' or (#value<=15 and string.match(value,'^%-?[1-9]%d*$')))
end
`;

export const publicationDigests = String.raw`
-- Expanded event records use unpadded base64url signatures.
local function digestText(raw)
    local digits='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_'
    local out={}
    local function at(n) return string.sub(digits,n+1,n+1) end
    for i=1,30,3 do
        local a,b,c=string.byte(raw,i,i+2)
        out[#out+1]=at(bit.rshift(a,2))..at(bit.band(a,3)*16+bit.rshift(b,4))
            ..at(bit.band(b,15)*4+bit.rshift(c,6))..at(bit.band(c,63))
    end
    local a,b=string.byte(raw,31,32)
    out[11]=at(bit.rshift(a,2))..at(bit.band(a,3)*16+bit.rshift(b,4))..at(bit.band(b,15)*4)
    return table.concat(out)
end
`;
