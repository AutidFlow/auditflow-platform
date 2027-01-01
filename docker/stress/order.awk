# Reads the enriched topic, one record per line, and checks the order of each customer.
# An event may come again only within a batch that another copy took over: then the
# records go back to its first event and continue from there. Prints numbers only.
# Exit code 0 means that no event is missing or out of order.
function field(name,    start) {
  start = index($0, "\"" name "\":\"")
  if (!start) return ""
  start += length(name) + 4
  return substr($0, start, index(substr($0, start), "\"") - 1)
}
{
  customer = field("customerId"); event = field("eventId"); records++
  # The private event is the first one of each customer, then evt-0, evt-1 and so on.
  if (event == "private-" customer) number = 0
  else if (event ~ /^evt-[0-9]+$/) number = substr(event, 5) + 1
  else { unknown++; next }
  if (number == expected[customer]) expected[customer]++
  else if (number > expected[customer]) { gaps++; expected[customer] = number + 1 }
  else { repeated++; if (number != last[customer] + 1) back++ }
  last[customer] = number
}
END {
  for (customer in expected) unique += expected[customer]
  print records + 0, unique + 0, repeated + 0, back + 0, gaps + 0, unknown + 0
  exit gaps + unknown > 0
}
