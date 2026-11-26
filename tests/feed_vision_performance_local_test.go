package tests

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

const feedVisionFixturePhotos = 1200

// Both arms retain the same stored vectors and likes. Only the server mode
// changes. Normalized vectors in distinct clusters exercise HNSW and scoring;
// real inference, media transfer and ranking quality are measured separately.
func seedFeedVisionPerformance(t *testing.T, p *pgxpool.Pool, readers, authors []string, mode string) {
	t.Helper()
	var initial string
	if err := p.QueryRow(context.Background(), "select rollout_mode from recsys.vision_settings").Scan(&initial); err != nil || initial != "off" {
		t.Fatal("start the visual benchmark with the isolated rollout off", err)
	}
	sbExec(t, p, `with selected as materialized (
        select id,author_id,row_number() over(order by text)::integer n
        from feed.posts where author_id=any($1::uuid[]) order by text limit $2
    ), drafts as (
        insert into feed.post_drafts(id,owner_id,published_at)
        select id,author_id,statement_timestamp() from selected returning id
    ), numbered as (
        select d.id,extensions.gen_random_uuid() photo_id,s.n from drafts d join selected s on s.id=d.id
    ), photos as (
        insert into feed.photo_uploads(id,draft_id,slot,position,declared_bytes,declared_mime,source_path,
            state,image_path,thumbnail_path,width,height,image_bytes,thumbnail_bytes,sha256)
        select photo_id,id,0,0,256,'image/jpeg',$3::text||photo_id||'/source',
            'attached',$3::text||photo_id||'/image.jpg',$3::text||photo_id||'/thumbnail.jpg',
            320,240,256,128,repeat(md5(photo_id::text),2)
        from numbered returning id,draft_id,sha256
    ), vectors as (
        insert into recsys.vision_embeddings(photo_id,post_id,source_sha,space,embedding)
        select a.id,a.draft_id,a.sha256,s.space,
            array(select case when axis=1+(k.n-1)%12 then .96::real
                when axis=13+(k.n-1)%756 then .28::real else 0::real end
                from generate_series(1,768) axis order by axis)::extensions.vector
        from photos a join numbered k on k.photo_id=a.id cross join recsys.vision_settings s
        returning post_id
    )
    update feed.posts p set photo_count=1 from vectors v where p.id=v.post_id`, authors, feedVisionFixturePhotos, "vision-perf/"+authors[0]+"/")
	// Distinct text topics keep the shared score budget representative. An
	// identical E5 vector for every caption makes many visual scores redundant.
	sbExec(t, p, `with captions as materialized (
        select id,row_number() over(order by text)::integer n
        from feed.posts where author_id=any($1::uuid[])
    )
    update recsys.post_embeddings e set embedding=
        array(select case when axis=1+(c.n-1)%64 then 1::real else 0::real end
            from generate_series(1,384) axis order by axis)::extensions.vector
    from captions c where e.post_id=c.id`, authors)
	sbExec(t, p, `with seeds as materialized (
        select e.post_id,p.version,row_number() over(order by p.text) n
        from recsys.vision_embeddings e join feed.posts p on p.id=e.post_id
        where p.author_id=any($2::uuid[]) order by p.text limit 120
    )
    insert into feed.post_likes(user_id,post_id,post_version,epoch)
    select u.id,s.post_id,s.version,1
    from unnest($1::uuid[]) with ordinality u(id,n)
    join seeds s on s.n=1+(u.n-1)%120`, readers, authors)
	sbExec(t, p, "select recsys.set_vision_rollout($1)", mode)
	t.Cleanup(func() { sbExec(t, p, "select recsys.set_vision_rollout('off')") })
}
