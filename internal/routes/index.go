package routes

// matchIndex maps include expressions to their subscriptions so admission only
// walks selector branches a topic can actually match. The registry rebuilds it
// lazily after any subscription change; every read happens under the relay's
// commit lock, so a single scratch buffer and a monotonic stamp provide
// allocation-free deduplication.
type matchIndex struct {
	root    *indexNode
	dirty   bool
	stamp   uint64
	scratch []*Subscription
}

type indexNode struct {
	literal  map[string]*indexNode
	star     *indexNode
	starStar *indexNode
	subs     []*Subscription
}

func (r *Registry) candidates(topic Topic) []*Subscription {
	if r.index.root == nil || r.index.dirty {
		root := &indexNode{}
		for _, sub := range r.items {
			for _, rule := range sub.filter.include {
				root.add(rule.parts, sub)
			}
		}
		r.index.root = root
		r.index.dirty = false
	}
	r.index.stamp++
	found := r.index.scratch[:0]
	r.index.root.collect(topic.parts, r.index.stamp, &found)
	kept := found[:0]
	for _, sub := range found {
		if !sub.filter.excluded(topic.parts) {
			kept = append(kept, sub)
		}
	}
	r.index.scratch = found
	return kept
}

func (n *indexNode) add(parts []string, sub *Subscription) {
	node := n
	for _, part := range parts {
		switch part {
		case "*":
			if node.star == nil {
				node.star = &indexNode{}
			}
			node = node.star
		case "**":
			if node.starStar == nil {
				node.starStar = &indexNode{}
			}
			node = node.starStar
		default:
			if node.literal == nil {
				node.literal = make(map[string]*indexNode)
			}
			child, ok := node.literal[part]
			if !ok {
				child = &indexNode{}
				node.literal[part] = child
			}
			node = child
		}
	}
	node.subs = append(node.subs, sub)
}

func (n *indexNode) collect(parts []string, stamp uint64, out *[]*Subscription) {
	if n.starStar != nil {
		stampSubs(n.starStar.subs, stamp, out)
	}
	if len(parts) == 0 {
		stampSubs(n.subs, stamp, out)
		return
	}
	if child, ok := n.literal[parts[0]]; ok {
		child.collect(parts[1:], stamp, out)
	}
	if n.star != nil {
		n.star.collect(parts[1:], stamp, out)
	}
}

// stampSubs appends each subscription once per match evaluation, no matter how
// many of its include expressions cover the topic.
func stampSubs(subs []*Subscription, stamp uint64, out *[]*Subscription) {
	for _, sub := range subs {
		if sub.marked != stamp {
			sub.marked = stamp
			*out = append(*out, sub)
		}
	}
}
